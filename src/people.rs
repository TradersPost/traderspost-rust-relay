//! Who is there: the people who are signed in, each on one or more devices.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use traderspost::Client;
use traderspost::streaming::{Endpoint, Subscription};

use crate::device::{Device, ENDED_ACCESS};
use crate::line::Line;
use crate::own_code::Heard;
use crate::refused::Refused;
use crate::relay::Hub;
use crate::sessions::{CHECK_EVERY, Joined, Session, person_at, session_at};
use crate::text::lock;
use crate::vault::StoreFailed;

/// A TradersPost account that is signed in, with the permissions it gave, on one or more devices. It is a handle: a clone is the same person.
///
/// As an argument of a call of your own it is who sent the request.
#[derive(Clone)]
pub struct Person(pub(crate) Arc<Member>);

impl Person {
    /// The id of the TradersPost account.
    pub fn account_id(&self) -> &str {
        &self.0.account.id
    }

    /// The name of the TradersPost account.
    pub fn name(&self) -> &str {
        &self.0.account.name
    }

    /// The SDK for this person, for your own calls.
    pub fn client(&self) -> &Client {
        &self.0.client
    }

    /// Gets your own code live data, which [`OwnCode::happened`](crate::OwnCode::happened) is told. Call it in
    /// [`OwnCode::start`](crate::OwnCode::start), or later while your own code runs.
    pub fn subscribe(&self, endpoint: Endpoint, subscription: Subscription) {
        let mut state = lock(&self.0.state);
        if lock(&self.0.own).is_none() {
            tracing::error!(
                "Nothing was subscribed: your own code does not run for this person here. Subscribe in `start`."
            );

            return;
        }
        let number = self.0.hub.number();
        self.0
            .line(&mut state, endpoint)
            .subscribe(number, subscription.clone());
        state.owned.entry(endpoint).or_default().push((number, subscription));
    }
}

impl fmt::Debug for Person {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Person").field(&self.account_id()).finish()
    }
}

/// People by what two sign-ins must have in common to share: the account and the permissions.
pub(crate) type People = Mutex<HashMap<String, Arc<Member>>>;

pub(crate) struct Member {
    pub(crate) hub: Arc<Hub>,
    pub(crate) key: String,
    account: Account,
    client: Client,
    /// Comes when nobody is signed in any more, or the server stops.
    pub(crate) stop: CancellationToken,
    /// Wakes the work on your own code before its time.
    pub(crate) look: Notify,
    /// Where your own code hears, while it runs here.
    pub(crate) own: Mutex<Option<Heard>>,
    pub(crate) state: Mutex<MemberState>,
}

/// Of the locks, this one comes before `own` and before that of a line.
pub(crate) struct MemberState {
    sessions: Vec<Arc<Session>>,
    lines: HashMap<Endpoint, Arc<Line>>,
    /// What your own code subscribed to, with a number for each.
    pub(crate) owned: HashMap<Endpoint, Vec<(u64, Subscription)>>,
    /// How many are connected here, and since when there are none.
    pub(crate) devices: usize,
    last_left: Option<Instant>,
    /// Whether somebody here sees to it that your own code runs, in this process or another.
    pub(crate) working: bool,
}

impl MemberState {
    /// The connection that is there.
    pub(crate) fn line(&self, endpoint: Endpoint) -> Option<&Arc<Line>> {
        self.lines.get(&endpoint)
    }
}

#[derive(Serialize, Deserialize)]
struct Account {
    id: String,
    name: String,
}

impl Hub {
    /// Finds the person of a sign-in, or makes them. Two sign-ins share only when they are for the same account and with the same permissions.
    pub(crate) async fn joined(self: &Arc<Self>, who: &Arc<Session>) -> Result<Person, Refused> {
        let _once = who.joining.lock().await;
        match &*lock(&who.joined) {
            Joined::Person(person) => return Ok(person.clone()),
            Joined::Over => return Err(Refused::ENDED),
            Joined::Nobody => {}
        }
        let account = self.account(who).await?;
        let mut may: Vec<&str> = who.scopes.iter().map(traderspost::oauth::Scope::as_str).collect();
        may.sort_unstable();
        let key = format!("{} {}", account.id, may.join(" "));

        let mut joined = lock(&who.joined);
        if matches!(*joined, Joined::Over) {
            return Err(Refused::ENDED); // meanwhile
        }
        let mut people = lock(&self.people);
        let member = match people.get(&key) {
            Some(member) => member.clone(),
            None => Member::new(self, key.clone(), account)?,
        };
        people.insert(key, member.clone());
        let mut state = lock(&member.state);
        state.sessions.push(who.clone());
        if self.config.always_on {
            member.need_own_code(&mut state);
        }
        drop(state);
        let person = Person(member);
        *joined = Joined::Person(person.clone());

        Ok(person)
    }

    /// Is asked once for a sign-in, and is then in the store.
    async fn account(self: &Arc<Self>, who: &Arc<Session>) -> Result<Account, Refused> {
        let at = person_at(&who.key);
        if let Some(known) = self.vault.load(&at).await? {
            return Ok(known);
        }
        let (hub, session) = (self.clone(), who.clone());
        let client = self.client_of(move || {
            let (hub, session) = (hub.clone(), session.clone());
            async move { hub.access_token(&session).await }
        })?;
        let asked = client.account().get().await?;
        let account = Account {
            id: asked.id.to_string(),
            name: asked.name,
        };
        self.vault.save(&at, &account, who.ends).await?;

        Ok(account)
    }

    /// Ends the live data of a sign-in. The other devices of the person go on, and nothing is left when there are none.
    pub(crate) fn left(&self, who: &Arc<Session>) {
        let Joined::Person(Person(member)) = std::mem::replace(&mut *lock(&who.joined), Joined::Over) else {
            return;
        };
        let mut people = lock(&self.people);
        let mut state = lock(&member.state);
        state.sessions.retain(|one| !Arc::ptr_eq(one, who));
        let over = state.sessions.is_empty();
        if over && people.get(&member.key).is_some_and(|one| Arc::ptr_eq(one, &member)) {
            people.remove(&member.key);
        }
        for line in state.lines.values() {
            line.disconnect(ENDED_ACCESS, Some(who));
        }
        drop(state);
        if over {
            member.stop.cancel();
        }
    }

    /// For a server that is always on: finds everybody who is signed in, when it starts and then once a minute, as they may have signed in or out
    /// in another process.
    pub(crate) async fn watch(self: Arc<Self>) {
        let watching = async {
            loop {
                if let Err(failed) = self.look().await {
                    tracing::warn!("The store did not say who is signed in: {failed}");
                }
                tokio::time::sleep(CHECK_EVERY).await;
            }
        };
        self.stop.run_until_cancelled(watching).await;
    }

    async fn look(self: &Arc<Self>) -> Result<(), StoreFailed> {
        // Those that are known before the store is asked: one that comes meanwhile is not gone.
        let known: Vec<_> = lock(&self.sessions).values().cloned().collect();
        let at = self.vault.keys(&session_at("")).await?;
        let there: HashSet<&str> = at.iter().filter_map(|at| at.strip_prefix("session/")).collect();
        for who in known.iter().filter(|who| !there.contains(who.key.as_str())) {
            self.drop_session(who);
        }
        for key in there {
            let Some(who) = self.find(key, false).await? else {
                continue;
            };
            match self.joined(&who).await {
                Ok(_) => {}
                Err(no) if no.is_unauthorized() => self.forget(&who).await,
                Err(no) => {
                    tracing::warn!("Your own code does not run yet for somebody, and is tried again: {no}");
                }
            }
        }

        Ok(())
    }
}

impl Member {
    fn new(hub: &Arc<Hub>, key: String, account: Account) -> traderspost::Result<Arc<Self>> {
        let itself = Arc::new(OnceLock::<Weak<Member>>::new());
        let member = itself.clone();
        let client = hub.client_of(move || {
            let member = member.get().and_then(Weak::upgrade);
            async move { Ok(member.ok_or(Refused::ENDED)?.access_token().await?.0) }
        })?;
        let member = Arc::new(Member {
            hub: hub.clone(),
            key,
            account,
            client,
            stop: hub.stop.child_token(),
            look: Notify::new(),
            own: Mutex::default(),
            state: Mutex::new(MemberState {
                sessions: Vec::new(),
                lines: HashMap::new(),
                owned: HashMap::new(),
                devices: 0,
                last_left: None,
                working: false,
            }),
        });
        let _ = itself.set(Arc::downgrade(&member)); // it is empty until here

        Ok(member)
    }

    /// A token of any sign-in of the person that is not over, and that sign-in.
    pub(crate) async fn access_token(&self) -> Result<(String, Arc<Session>), Refused> {
        let sessions = lock(&self.state).sessions.clone();
        let mut last = Refused::ENDED;
        for who in sessions {
            match self.hub.access_token(&who).await {
                Ok(token) => return Ok((token, who)),
                Err(no) => {
                    if no == Refused::ENDED {
                        self.hub.drop_session(&who);
                    }
                    last = no;
                }
            }
        }

        Err(last)
    }

    /// Puts a sign-in behind the others of the person, so that another one is used first.
    pub(crate) fn put_last(&self, who: &Arc<Session>) {
        let sessions = &mut lock(&self.state).sessions;
        if let Some(at) = sessions.iter().position(|one| Arc::ptr_eq(one, who)) {
            sessions[at..].rotate_left(1);
        }
    }

    /// The connection for one kind of data. It is made when somebody needs it.
    fn line(self: &Arc<Self>, state: &mut MemberState, endpoint: Endpoint) -> Arc<Line> {
        state
            .lines
            .entry(endpoint)
            .or_insert_with(|| Line::start(self, endpoint))
            .clone()
    }

    /// A device connects. There is no line for it when its sign-in ended meanwhile.
    pub(crate) fn arrived(self: &Arc<Self>, device: &Arc<Device>, endpoint: Endpoint) -> Option<Arc<Line>> {
        let mut state = lock(&self.state);
        if !state.sessions.iter().any(|one| Arc::ptr_eq(one, &device.who)) {
            return None;
        }
        state.devices += 1;
        self.need_own_code(&mut state);
        let line = self.line(&mut state, endpoint);
        line.join(device);

        Some(line)
    }

    /// Takes a device off. What it used ends a little later, when nobody needs it any more.
    pub(crate) fn device_left(self: &Arc<Self>, line: &Line, device: &Device) {
        let mut state = lock(&self.state);
        line.leave(device);
        state.devices -= 1;
        state.last_left = Some(Instant::now());
        drop(state);
        let member = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = member.stop.cancelled() => {}
                () = tokio::time::sleep(member.hub.times.linger) => member.settle(),
            }
            member.look.notify_one();
        });
    }

    /// Ends the connections to TradersPost that nobody needs.
    pub(crate) fn settle(&self) {
        let state = &mut *lock(&self.state);
        let (owned, linger) = (&state.owned, self.hub.times.linger);
        state.lines.retain(|endpoint, line| {
            let needed = owned.contains_key(endpoint) || line.in_use(linger);
            if !needed {
                line.stop.cancel();
            }

            needed
        });
    }

    /// Whether your own code should run for this person.
    pub(crate) fn wanted(&self, state: &MemberState) -> bool {
        let recently = state
            .last_left
            .is_some_and(|left| left.elapsed() < self.hub.times.linger);

        !self.stop.is_cancelled() && (self.hub.config.always_on || state.devices > 0 || recently)
    }
}
