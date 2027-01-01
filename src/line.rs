//! One connection to TradersPost, for one kind of data of one person.
//!
//! All of their devices on this process and your own code share it. What a device subscribes to stays its own, so TradersPost sends each its own
//! snapshot. Your own code gets the messages of the SDK. The devices get the frames as they came, see `tap.rs`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::value::{RawValue, to_raw_value};
use serde_json::{Map, Value};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use traderspost::Client;
use traderspost::streaming::{Endpoint, Event, Message, StreamControl, StreamError, StreamHandle, Subscription};

use crate::device::{Device, ENDED_ACCESS, LASTS, RESTART, Why};
use crate::people::Member;
use crate::sessions::Session;
use crate::tap::Tap;
use crate::text::{lock, new_secret, time};

const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// TradersPost answers a repeated resync within 5 seconds with a refusal, and so does this server.
const RESYNC_EVERY: Duration = Duration::from_secs(5);
/// What the SDK is told to subscribe to for a device. What the device asked for goes out in its place.
const STAND_IN: &str = "traderspost-relay-";

/// A message, of which only the first level is read.
pub(crate) type Frame = BTreeMap<String, Box<RawValue>>;

pub(crate) struct Line {
    pub(crate) endpoint: Endpoint,
    pub(crate) stop: CancellationToken,
    /// What TradersPost said when it greeted this server, while the connection is there.
    hello: watch::Sender<Option<Arc<Frame>>>,
    /// The sign-in whose token this connection was opened with.
    using: Mutex<Option<Arc<Session>>>,
    state: Mutex<LineState>,
}

#[derive(Default)]
struct LineState {
    devices: HashMap<u64, Seat>,
    last_left: Option<Instant>,
    /// What the SDK is asked for, while there is a stream.
    asks: Option<mpsc::UnboundedSender<Ask>>,
    /// Those of devices, by the number that this server gave them.
    subscriptions: HashMap<u64, DeviceSubscription>,
    count: u64,
    /// Those numbers by the id of the command that the SDK sent, and by the id that TradersPost gave.
    sent: HashMap<String, u64>,
    known: HashMap<String, u64>,
    /// The subscriptions of your own code, in the same two ways.
    own_sent: HashSet<String>,
    own_known: HashSet<String>,
}

/// A device on this line.
struct Seat {
    device: Arc<Device>,
    greeted: bool,
    /// The number of each of its subscriptions, by what the device calls it.
    subscriptions: HashMap<String, u64>,
    count: u64,
    /// Each device gets numbers of its own, without the gaps that the messages of others would leave.
    numbers: HashMap<String, u64>,
}

struct DeviceSubscription {
    device: Arc<Device>,
    /// What the device calls it, and its `subscribe`.
    id: String,
    command: Map<String, Value>,
    /// When it was subscribed to once more, for a resync.
    resynced: Option<Instant>,
}

enum Ask {
    Subscribe(u64, Box<Subscription>),
    Unsubscribe(u64),
}

/// What became of a resync.
pub(crate) enum Resync {
    Asked,
    Unknown,
    TooSoon,
}

impl Line {
    pub(crate) fn start(member: &Arc<Member>, endpoint: Endpoint) -> Arc<Self> {
        let line = Arc::new(Line {
            endpoint,
            stop: member.stop.child_token(),
            hello: watch::Sender::new(None),
            using: Mutex::default(),
            state: Mutex::default(),
        });
        tokio::spawn(line.clone().run(member.clone()));

        line
    }

    // --- The connection ---------------------------------------------------------------------------------------------------------------

    /// Keeps the connection. The SDK connects again by itself, and this does when the SDK gives up, such as when the sign-in it used is over.
    async fn run(self: Arc<Self>, member: Arc<Member>) {
        let mut failures = 0;
        while !self.stop.is_cancelled() {
            let started = Instant::now();
            match self.open(&member) {
                Ok(mut stream) => {
                    while let Some(Some(event)) = self.stop.run_until_cancelled(stream.next()).await {
                        self.take(&member, event);
                    }
                    lock(&self.state).asks = None;
                    stream.close().await;
                }
                Err(error) => tracing::error!("The {} connection cannot be made: {error}", self.endpoint.as_str()),
            }
            self.lost(RESTART);
            if started.elapsed() > LONGEST_WAIT {
                failures = 0;
            }
            let wait = LONGEST_WAIT.min(Duration::from_secs(1 << failures.min(5)));
            self.stop.run_until_cancelled(tokio::time::sleep(wait)).await;
            failures += 1;
        }
        // One that came at the last moment.
        let stopping = member.hub.stop.is_cancelled();
        self.lost(if stopping { RESTART } else { ENDED_ACCESS });
    }

    fn open(self: &Arc<Self>, member: &Arc<Member>) -> traderspost::Result<StreamHandle> {
        let (line, person) = (self.clone(), member.clone());
        let client: Client = member.hub.client_of(move || {
            let (line, person) = (line.clone(), person.clone());
            async move {
                let (token, who) = person.access_token().await?;
                *lock(&line.using) = Some(who);

                Ok(token)
            }
        })?;
        // The SDK ends a stream when its last subscription was refused. So there is one that is never sent, and never answered.
        let stream = client
            .stream(self.endpoint)
            .connector(Tap(self.clone()))
            .subscribe(self.stand_in(0))
            .connect()?;
        let (asks, asked) = mpsc::unbounded_channel();
        tokio::spawn(ask_all(stream.control(), asked));
        let owners = lock(&member.state);
        for (number, one) in owners.owned.get(&self.endpoint).into_iter().flatten() {
            let _ = asks.send(Ask::Subscribe(*number, one.clone().into()));
        }
        lock(&self.state).asks = Some(asks);

        Ok(stream)
    }

    fn stand_in(&self, number: u64) -> Subscription {
        let name = format!("{STAND_IN}{number}");
        match self.endpoint {
            Endpoint::Market => Subscription::quotes([name]),
            Endpoint::Trading => Subscription::orders().accounts([name]),
            _ => Subscription::app_events_on([name]),
        }
    }

    fn take(&self, member: &Member, event: Result<Event, StreamError>) {
        let endpoint = self.endpoint.as_str();
        match event {
            Ok(Event::Message(message)) => {
                if self.is_own(&message) {
                    member.hear(message);
                }
            }
            Ok(Event::Reconnecting { reason, .. }) => {
                tracing::warn!("There is no {endpoint} connection to TradersPost, and it is made again: {reason}");
                // Those that still wait for it. When it was lost, the others know already.
                if self.hello.borrow().is_none() {
                    self.disconnect(RESTART, None);
                }
            }
            Ok(Event::RenewalFailed { reason }) => {
                tracing::warn!("The {endpoint} connection to TradersPost was not renewed: {reason}");
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!("The {endpoint} connection to TradersPost ended: {error}");
                self.another(member, &error);
            }
        }
    }

    /// Moves on to another device of the person when TradersPost does not take the sign-in of this one any more.
    fn another(&self, member: &Member, error: &StreamError) {
        let Some(who) = lock(&self.using).take() else {
            return;
        };
        match error {
            StreamError::Session(error) if error.is_authentication() => {
                let hub = member.hub.clone();
                hub.drop_session(&who);
                tokio::spawn(async move { hub.forget(&who).await });
            }
            StreamError::AccessRemoved => member.put_last(&who),
            _ => {}
        }
    }

    /// There is a new connection.
    pub(crate) fn opened(&self) {
        let mut state = lock(&self.state);
        state.own_sent.clear();
        state.own_known.clear();
    }

    /// The connection is gone. The devices would think that they are connected, with prices that are old. They connect again, and get a snapshot.
    pub(crate) fn lost(&self, why: Why) {
        self.disconnect(why, None);
        self.hello.send_replace(None);
        let mut state = lock(&self.state);
        // What TradersPost called them ends with the connection.
        state.subscriptions.clear();
        state.sent.clear();
        state.known.clear();
    }

    /// Disconnects the devices, or those of one sign-in.
    pub(crate) fn disconnect(&self, why: Why, of: Option<&Arc<Session>>) {
        let state = lock(&self.state);
        let devices = state.devices.values().map(|seat| &seat.device);
        devices
            .filter(|device| of.is_none_or(|who| Arc::ptr_eq(who, &device.who)))
            .for_each(|device| device.end(why));
    }

    // --- For your own code ------------------------------------------------------------------------------------------------------------

    /// Without a stream nothing happens here: it is asked for when there is one.
    pub(crate) fn subscribe(&self, number: u64, subscription: Subscription) {
        lock(&self.state).ask(Ask::Subscribe(number, subscription.into()));
    }

    pub(crate) fn forget_owned(&self, numbers: impl Iterator<Item = u64>) {
        let mut state = lock(&self.state);
        numbers.for_each(|number| state.ask(Ask::Unsubscribe(number)));
        state.own_sent.clear();
        state.own_known.clear();
    }

    fn is_own(&self, message: &Message) -> bool {
        let ids = match message {
            Message::Quote(one) => &one.subscriptions,
            Message::Bar(one) => &one.subscriptions,
            Message::Status(one) => &one.subscriptions,
            Message::Order(one) => &one.subscriptions,
            Message::Position(one) => &one.subscriptions,
            Message::Snapshot(one) => &one.subscriptions,
            Message::AppEvent(one) => &one.subscriptions,
            Message::Unrecognized(one) => one.subscriptions.as_deref().unwrap_or_default(),
            Message::AccessChanged(_) => return true,
            _ => return false,
        };
        let state = lock(&self.state);

        ids.iter().any(|id| state.own_known.contains(id))
    }

    // --- For the devices --------------------------------------------------------------------------------------------------------------

    pub(crate) fn join(&self, device: &Arc<Device>) {
        let seat = Seat {
            device: device.clone(),
            greeted: false,
            subscriptions: HashMap::new(),
            count: 0,
            numbers: HashMap::new(),
        };
        lock(&self.state).devices.insert(device.id, seat);
    }

    pub(crate) fn leave(&self, device: &Device) {
        let mut state = lock(&self.state);
        if let Some(seat) = state.devices.remove(&device.id) {
            for number in seat.subscriptions.into_values() {
                state.forget(number);
            }
        }
        state.last_left = Some(Instant::now());
    }

    pub(crate) fn in_use(&self, linger: Duration) -> bool {
        let state = lock(&self.state);

        !state.devices.is_empty() || state.last_left.is_some_and(|left| left.elapsed() < linger)
    }

    /// Waits for the connection, and greets the device as TradersPost does.
    pub(crate) async fn greet(&self, device: &Device) {
        let mut waiting = self.hello.subscribe();
        let hello = waiting
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|hello| hello.clone());
        let Some(mut hello) = hello.map(|hello| (*hello).clone()) else {
            return;
        };
        hello.insert("session_id".to_owned(), raw(&new_secret()));
        hello.insert("expires_at".to_owned(), raw(&time(SystemTime::now() + LASTS)));
        let mut state = lock(&self.state);
        if let Some(seat) = state.devices.get_mut(&device.id) {
            seat.greeted = true;
            device.write(&hello);
        }
    }

    /// Subscribes for a device.
    pub(crate) fn ask(&self, device: &Arc<Device>, command: Map<String, Value>) {
        let mut state = lock(&self.state);
        let Some(seat) = state.devices.get_mut(&device.id) else {
            return;
        };
        seat.count += 1;
        let one = DeviceSubscription {
            device: device.clone(),
            id: format!("sub-{}", seat.count),
            command,
            resynced: None,
        };
        self.send(&mut state, one);
    }

    fn send(&self, state: &mut LineState, one: DeviceSubscription) {
        if self.hello.borrow().is_none() {
            return; // the connection was lost, and the device is told so
        }
        state.count += 1;
        let number = state.count;
        if let Some(seat) = state.devices.get_mut(&one.device.id) {
            seat.subscriptions.insert(one.id.clone(), number);
            state.subscriptions.insert(number, one);
            state.ask(Ask::Subscribe(number, self.stand_in(number).into()));
        }
    }

    /// Says whether there was one.
    pub(crate) fn unsubscribe(&self, device: &Device, id: &str) -> bool {
        let mut state = lock(&self.state);
        let number = state
            .devices
            .get(&device.id)
            .and_then(|seat| seat.subscriptions.get(id).copied());

        number.and_then(|number| state.forget(number)).is_some()
    }

    /// Subscribes once more, which brings a snapshot for this device alone.
    pub(crate) fn resync(&self, device: &Device, id: &str) -> Resync {
        let mut state = lock(&self.state);
        let number = state
            .devices
            .get(&device.id)
            .and_then(|seat| seat.subscriptions.get(id).copied());
        let Some((number, one)) = number.and_then(|number| Some((number, state.subscriptions.get(&number)?))) else {
            return Resync::Unknown;
        };
        if one.resynced.is_some_and(|at| at.elapsed() < RESYNC_EVERY) {
            return Resync::TooSoon;
        }
        if let Some(mut one) = state.forget(number) {
            one.resynced = Some(Instant::now());
            self.send(&mut state, one);
        }

        Resync::Asked
    }

    // --- What goes to TradersPost, and what comes ---------------------------------------------------------------------------------------

    /// What is sent in place of a command of the SDK, or `None` for nothing.
    pub(crate) fn command(&self, text: String) -> Option<String> {
        let asked: Value = serde_json::from_str(&text).unwrap_or_default();
        let (Some("subscribe"), Some(id)) = (asked["op"].as_str(), asked["id"].as_str()) else {
            return Some(text);
        };
        let first = |name: &str| asked[name][0].as_str()?.strip_prefix(STAND_IN)?.parse().ok();
        let number: Option<u64> = ["symbols", "accounts", "channels"].into_iter().find_map(first);
        let mut state = lock(&self.state);
        let Some(number) = number else {
            state.own_sent.insert(id.to_owned());

            return Some(text);
        };
        let mut command = state.subscriptions.get(&number)?.command.clone();
        command.insert("id".to_owned(), id.into());
        state.sent.insert(id.to_owned(), number);

        serde_json::to_string(&command).ok()
    }

    /// Gives a frame of TradersPost to the devices it is for.
    pub(crate) fn heard(&self, text: &str) {
        let Ok(frame) = serde_json::from_str::<Frame>(text) else {
            return;
        };
        let kind: String = read(&frame, "type");
        if kind == "hello" {
            self.hello.send_replace(Some(Arc::new(frame)));

            return;
        }
        let mut state = lock(&self.state);
        match kind.as_str() {
            "subscribed" => state.subscribed(frame),
            "error" => state.refused(frame),
            "unsubscribed" => state.unsubscribed(frame),
            "pong" | "reauthorized" | "goodbye" => {}
            "access.changed" => {
                let greeted = state.devices.values().filter(|seat| seat.greeted);
                greeted.for_each(|seat| seat.device.write(&frame));
            }
            _ => state.event(&frame, kind == "snapshot"),
        }
    }
}

impl LineState {
    fn ask(&self, ask: Ask) {
        if let Some(asks) = &self.asks {
            let _ = asks.send(ask); // it fails when the stream has just ended, and then the next one is asked
        }
    }

    /// Takes a subscription of a device away, at TradersPost too.
    fn forget(&mut self, number: u64) -> Option<DeviceSubscription> {
        self.ask(Ask::Unsubscribe(number));
        self.sent.retain(|_, one| *one != number);
        self.known.retain(|_, one| *one != number);
        let one = self.subscriptions.remove(&number)?;
        if let Some(seat) = self.devices.get_mut(&one.device.id) {
            seat.subscriptions.remove(&one.id);
        }

        Some(one)
    }

    fn subscribed(&mut self, mut frame: Frame) {
        let (id, given): (String, String) = (read(&frame, "id"), read(&frame, "subscription_id"));
        if self.own_sent.contains(&id) {
            self.own_known.insert(given);

            return;
        }
        let Some(number) = self.sent.get(&id) else {
            return;
        };
        self.known.insert(given, *number);
        // After a resync the device has its answer from the first time.
        if let Some(one) = self.subscriptions.get(number).filter(|one| one.resynced.is_none()) {
            one.answers(&mut frame);
            frame.insert("subscription_id".to_owned(), raw(&one.id));
            one.device.write(&frame);
        }
    }

    fn refused(&mut self, mut frame: Frame) {
        let number = self.sent.get(&read::<String>(&frame, "id")).copied();
        if let Some(one) = number.and_then(|number| self.forget(number)) {
            one.answers(&mut frame);
            one.device.write(&frame);
        } else {
            tracing::warn!("TradersPost refused something: {}", read::<String>(&frame, "message"));
        }
    }

    /// Only one that ended by itself is news: the others were asked for, and are answered already.
    fn unsubscribed(&mut self, mut frame: Frame) {
        let number = self.known.get(&read::<String>(&frame, "subscription_id")).copied();
        if let Some(one) = number.and_then(|number| self.forget(number)) {
            frame.remove("id");
            frame.insert("subscription_id".to_owned(), raw(&one.id));
            one.device.write(&frame);
        }
    }

    fn event(&mut self, frame: &Frame, is_snapshot: bool) {
        let ids: Vec<String> = read(frame, "subscriptions");
        let mut theirs: BTreeMap<u64, (Vec<&str>, bool)> = BTreeMap::new();
        for id in &ids {
            if let Some(one) = self.known.get(id).and_then(|number| self.subscriptions.get(number)) {
                let (ids, again) = theirs.entry(one.device.id).or_default();
                ids.push(&one.id);
                *again |= one.resynced.is_some();
            }
        }
        for (device, (ids, again)) in theirs {
            let Some(seat) = self.devices.get_mut(&device) else {
                continue;
            };
            let mut mine = frame.clone();
            mine.insert("subscriptions".to_owned(), raw(&ids));
            if is_snapshot && again {
                mine.insert("reason".to_owned(), raw("client_requested"));
            }
            number(&mut seat.numbers, &mut mine);
            seat.device.write(&mine);
        }
    }
}

impl DeviceSubscription {
    /// Gives an answer the id that the device gave its `subscribe`.
    fn answers(&self, frame: &mut Frame) {
        frame.remove("id");
        if let Some(id) = self.command.get("id") {
            frame.insert("id".to_owned(), raw(id));
        }
    }
}

/// Gives orders and positions the next number of their account. The parts of a snapshot share one.
fn number(numbers: &mut HashMap<String, u64>, frame: &mut Frame) {
    if read::<Value>(frame, "seq").is_null() {
        return;
    }
    let context: Value = read(frame, "context");
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let (account, mode) = (text(&context["connection_account_id"]), text(&context["mode"]));
    let last = numbers
        .entry(format!("{account} {mode} {}", read::<String>(frame, "channel")))
        .or_default();
    if read::<u64>(frame, "part") < 2 {
        *last += 1;
    }
    frame.insert("seq".to_owned(), raw(last));
}

/// Asks the SDK, one after the other. It has a task of its own, as the SDK lets it wait when much is asked.
async fn ask_all(control: StreamControl, mut asked: mpsc::UnboundedReceiver<Ask>) {
    let mut ids = HashMap::new();
    while let Some(ask) = asked.recv().await {
        match ask {
            Ask::Subscribe(number, subscription) => match control.subscribe(*subscription).await {
                Ok(id) => drop(ids.insert(number, id)),
                Err(StreamError::Closed) => return,
                Err(error) => tracing::error!("Nothing was subscribed: {error}"),
            },
            Ask::Unsubscribe(number) => {
                if let Some(id) = ids.remove(&number) {
                    let _ = control.unsubscribe(&id).await; // without a stream it is over anyway
                }
            }
        }
    }
}

/// A field of a frame, or nothing when it is not there or is something else.
fn read<T: DeserializeOwned + Default>(frame: &Frame, name: &str) -> T {
    frame
        .get(name)
        .and_then(|value| serde_json::from_str(value.get()).ok())
        .unwrap_or_default()
}

fn raw<T: Serialize + ?Sized>(value: &T) -> Box<RawValue> {
    to_raw_value(value).expect("what is given here can always be written")
}
