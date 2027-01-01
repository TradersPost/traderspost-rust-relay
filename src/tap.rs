//! Sits between the SDK and the connection to TradersPost. The SDK keeps the connection: sessions, tickets, pings, renewals, and how fast commands
//! may come. Here the devices get the frames as they came, and their subscriptions go out as they asked for them.

use std::sync::Arc;

use traderspost::streaming::{
    ConnectError, ConnectRequest, Connector, Frame, Socket, SocketError, WebSocketConnector, async_trait,
};

use crate::device::{IDLE, RESTART};
use crate::line::Line;

pub(crate) struct Tap(pub(crate) Arc<Line>);

#[async_trait]
impl Connector for Tap {
    async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError> {
        let inner = WebSocketConnector::default().connect(request).await?;
        self.0.opened();

        Ok(Box::new(Tapped {
            inner,
            line: self.0.clone(),
        }))
    }
}

struct Tapped {
    inner: Box<dyn Socket>,
    line: Arc<Line>,
}

#[async_trait]
impl Socket for Tapped {
    async fn send(&mut self, text: String) -> Result<(), SocketError> {
        match self.line.command(text) {
            Some(text) => self.inner.send(text).await,
            None => Ok(()),
        }
    }

    async fn recv(&mut self) -> Result<Frame, SocketError> {
        let frame = self.inner.recv().await?;
        match &frame {
            Frame::Text(text) => self.line.heard(text),
            Frame::Close(Some(code)) if *code == IDLE.code => self.line.lost(IDLE),
            _ => {}
        }

        Ok(frame)
    }

    async fn close(&mut self) {
        self.line.lost(RESTART);
        self.inner.close().await;
    }
}

/// However it ends, the devices hear of it.
impl Drop for Tapped {
    fn drop(&mut self) {
        self.line.lost(RESTART);
    }
}
