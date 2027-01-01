//! Your own code runs for a person while it is wanted, and in one process at a time.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Instant;

use futures_util::FutureExt;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use traderspost::streaming::Message;

use crate::config::OwnCode;
use crate::people::{Member, MemberState, Person};
use crate::text::{hash, lock, new_secret};
use crate::vault::STORE;

/// What your own code may be behind.
const BEHIND: usize = 8192;

/// Your own code has a queue of its own, so slow code holds up no device.
pub(crate) type Heard = mpsc::Sender<Message>;

/// Your own code while it runs for a person in this process.
struct Running {
    stop: CancellationToken,
    task: JoinHandle<()>,
}

/// The claim of this process on a person's own code.
struct Claim {
    key: String,
    holder: String,
}

impl Member {
    pub(crate) fn hear(&self, message: Message) {
        let Some(heard) = lock(&self.own).clone() else {
            return;
        };
        if let Err(TrySendError::Full(message)) = heard.try_send(message) {
            tracing::error!(
                "Your own code is too slow: a message of type {} was dropped",
                message.kind()
            );
        }
    }

    /// Sees to it that your own code runs somewhere.
    pub(crate) fn need_own_code(self: &Arc<Self>, state: &mut MemberState) {
        let Some(code) = &self.hub.config.own_code else {
            return;
        };
        if !state.working && !self.stop.is_cancelled() {
            state.working = true;
            self.hub.tasks.spawn(self.clone().work(code.clone()));
        }
    }

    /// Goes on for as long as your own code is wanted. This process needs the claim. The others ask for the claim too, and get it when this one
    /// gives it back or dies.
    async fn work(self: Arc<Self>, code: Arc<dyn OwnCode>) {
        let times = self.hub.times;
        let claim = Claim {
            key: format!("own/{}", hash(&self.key)),
            holder: new_secret(),
        };
        let mut running: Option<Running> = None;
        let mut claimed = Instant::now();
        loop {
            {
                let mut state = lock(&self.state);
                if !self.wanted(&state) && running.is_none() {
                    state.working = false;

                    return;
                }
            }
            let asked = Instant::now();
            let mut mine = self.wanted(&lock(&self.state));
            if mine {
                mine = match self.hub.vault.claim(&claim.key, &claim.holder, times.claim_lasts).await {
                    Ok(mine) => {
                        claimed = if mine { asked } else { claimed };
                        mine
                    }
                    Err(failed) => {
                        tracing::warn!("The store did not say who runs your own code: {failed}");
                        // Nobody else gets the claim before it is over. It stops while there is time to ask once more.
                        running.is_some() && claimed.elapsed() + times.claim_every + STORE < times.claim_lasts
                    }
                };
            }
            match running.take() {
                Some(one) if !mine => {
                    self.end(one, &claim).await;

                    continue;
                }
                None if mine => running = Some(self.begin(code.clone())),
                same => running = same,
            }
            tokio::select! {
                () = self.stop.cancelled() => {}
                () = self.look.notified() => {}
                () = tokio::time::sleep(times.claim_every) => {}
            }
        }
    }

    fn begin(self: &Arc<Self>, code: Arc<dyn OwnCode>) -> Running {
        let (heard, mut hears) = mpsc::channel(BEHIND);
        *lock(&self.own) = Some(heard);
        let stop = self.stop.child_token();
        let (who, stopped) = (Person(self.clone()), stop.clone());
        let task = tokio::spawn(async move {
            guard(code.start(&who)).await;
            while let Some(Some(message)) = stopped.run_until_cancelled(hears.recv()).await {
                guard(code.happened(&who, message, &stopped)).await;
            }
        });

        Running { stop, task }
    }

    /// The claim stays until your own code has stopped. Otherwise two processes could do the same.
    async fn end(&self, mut running: Running, claim: &Claim) {
        let (vault, times) = (&self.hub.vault, self.hub.times);
        running.stop.cancel();
        while tokio::time::timeout(times.claim_every, &mut running.task)
            .await
            .is_err()
        {
            match vault.claim(&claim.key, &claim.holder, times.claim_lasts).await {
                Ok(true) => {}
                Ok(false) => tracing::error!("Your own code is slow to stop, and another process has the claim by now"),
                Err(failed) => {
                    tracing::error!("Your own code is slow to stop, and may run in another process by now: {failed}")
                }
            }
        }
        self.forget_owned();
        vault.give_back(&claim.key, &claim.holder).await;
    }

    /// Takes away what your own code subscribed to.
    fn forget_owned(&self) {
        let mut state = lock(&self.state);
        *lock(&self.own) = None;
        for (endpoint, owned) in std::mem::take(&mut state.owned) {
            if let Some(line) = state.line(endpoint) {
                line.forget_owned(owned.into_iter().map(|(number, _)| number));
            }
        }
        drop(state);
        self.settle();
    }
}

/// Keeps the server up when your own code panics.
pub(crate) async fn guard(code: impl Future<Output = ()>) {
    if let Err(panic) = AssertUnwindSafe(code).catch_unwind().await {
        tracing::error!("Your own code failed: {}", said(panic.as_ref()));
    }
}

fn said(panic: &(dyn Any + Send)) -> &str {
    let text = panic.downcast_ref::<String>().map(String::as_str);

    text.or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("it panicked")
}
