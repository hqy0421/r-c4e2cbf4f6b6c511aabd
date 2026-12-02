use crate::error::{ProtocolError, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DirectionState {
    Open,
    FinQueued { final_size: u64 },
    FinSent { final_size: u64 },
    Finished { final_size: u64 },
    Reset { code: u64, final_size: u64 },
}

impl DirectionState {
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Finished { .. } | Self::Reset { .. })
    }

    pub fn is_reset(&self) -> bool {
        matches!(self, Self::Reset { .. })
    }

    pub fn is_finished(&self) -> bool {
        matches!(self, Self::Finished { .. })
    }

    pub fn final_size(&self) -> Option<u64> {
        match self {
            Self::Open => None,
            Self::FinQueued { final_size }
            | Self::FinSent { final_size }
            | Self::Finished { final_size }
            | Self::Reset { final_size, .. } => Some(*final_size),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamLifecycle {
    pub send: DirectionState,
    pub receive: DirectionState,
}

impl Default for StreamLifecycle {
    fn default() -> Self {
        Self {
            send: DirectionState::Open,
            receive: DirectionState::Open,
        }
    }
}

impl StreamLifecycle {
    pub fn queue_fin(&mut self, final_size: u64) -> Result<()> {
        match self.send.clone() {
            DirectionState::Open => {
                self.send = DirectionState::FinQueued { final_size };
                Ok(())
            }
            DirectionState::FinQueued { final_size: old }
            | DirectionState::FinSent { final_size: old }
            | DirectionState::Finished { final_size: old }
                if old == final_size => Ok(()),
            DirectionState::Reset { .. } => Err(ProtocolError::InvalidTransition {
                object: "send stream",
                detail: "cannot queue FIN after reset".into(),
            }),
            state => Err(ProtocolError::FinalSizeChanged {
                previous: state.final_size().unwrap_or(0),
                received: final_size,
            }),
        }
    }

    pub fn mark_fin_sent(&mut self) -> Result<()> {
        match self.send.clone() {
            DirectionState::FinQueued { final_size } => {
                self.send = DirectionState::FinSent { final_size };
                Ok(())
            }
            DirectionState::FinSent { .. }
            | DirectionState::Finished { .. }
            | DirectionState::Reset { .. } => Ok(()),
            _ => Err(ProtocolError::InvalidTransition {
                object: "send stream",
                detail: "FIN was not queued".into(),
            }),
        }
    }

    pub fn mark_fin_acked(&mut self) -> Result<()> {
        match self.send.clone() {
            DirectionState::FinSent { final_size } => {
                self.send = DirectionState::Finished { final_size };
                Ok(())
            }
            // A late ACK for a FIN-bearing packet must not overturn a reset or
            // repeat the finished transition; the recorded final size already
            // pins the stream's extent.
            DirectionState::Finished { .. } | DirectionState::Reset { .. } => Ok(()),
            _ => Err(ProtocolError::InvalidTransition {
                object: "send stream",
                detail: "FIN cannot be acknowledged before it is sent".into(),
            }),
        }
    }

    /// A reset is terminal for the send direction. It never reduces the final
    /// size already advertised by a queued or sent FIN, and a duplicate reset
    /// carrying the same final size is a no-op so retransmitted control frames
    /// settle idempotently.
    pub fn reset_send(&mut self, code: u64, final_size: u64) -> Result<()> {
        if let Some(previous) = self.send.final_size() {
            if previous != final_size {
                return Err(ProtocolError::FinalSizeChanged {
                    previous,
                    received: final_size,
                });
            }
        }
        if let DirectionState::Reset {
            code: existing_code, ..
        } = self.send
        {
            if existing_code == code {
                return Ok(());
            }
        }
        self.send = DirectionState::Reset { code, final_size };
        Ok(())
    }

    pub fn receive_fin(&mut self, final_size: u64, delivered: bool) -> Result<()> {
        if let Some(previous) = self.receive.final_size() {
            if previous != final_size {
                return Err(ProtocolError::FinalSizeChanged {
                    previous,
                    received: final_size,
                });
            }
        }
        // A reset already terminated this direction; a retransmitted FIN keeps
        // the same final size but must not resurrect readable state.
        if self.receive.is_reset() {
            return Ok(());
        }
        if self.receive.is_finished() {
            return Ok(());
        }
        self.receive = if delivered {
            DirectionState::Finished { final_size }
        } else {
            DirectionState::FinSent { final_size }
        };
        Ok(())
    }

    pub fn mark_receive_delivered(&mut self, delivered_offset: u64) -> Result<()> {
        match self.receive.clone() {
            DirectionState::FinSent { final_size } if delivered_offset == final_size => {
                self.receive = DirectionState::Finished { final_size };
                Ok(())
            }
            DirectionState::Finished { final_size } if delivered_offset > final_size => {
                Err(ProtocolError::InvalidTransition {
                    object: "receive stream",
                    detail: format!("delivered offset {delivered_offset} passed final size"),
                })
            }
            // Open, FinSent below the final size, and either terminal state are
            // stable observations that require no transition.
            _ => Ok(()),
        }
    }

    /// A receive-side reset records that the peer abandoned the direction. It
    /// must never overwrite a cleanly finished delivery, and a duplicate reset
    /// with the same final size is a no-op.
    pub fn reset_receive(&mut self, code: u64, final_size: u64) -> Result<()> {
        if let Some(previous) = self.receive.final_size() {
            if previous != final_size {
                return Err(ProtocolError::FinalSizeChanged {
                    previous,
                    received: final_size,
                });
            }
        }
        // The complete payload was already delivered: the finished result is
        // the surviving outcome even if a reset races it on the wire.
        if self.receive.is_finished() {
            return Ok(());
        }
        if let DirectionState::Reset {
            code: existing_code, ..
        } = self.receive
        {
            if existing_code == code {
                return Ok(());
            }
        }
        self.receive = DirectionState::Reset { code, final_size };
        Ok(())
    }

    pub fn reclaimable(&self) -> bool {
        self.send.terminal() && self.receive.terminal()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_fin_does_not_close_receive_direction() {
        let mut state = StreamLifecycle::default();
        state.queue_fin(4).unwrap();
        state.mark_fin_sent().unwrap();
        state.mark_fin_acked().unwrap();
        assert!(state.send.terminal());
        assert_eq!(state.receive, DirectionState::Open);
        assert!(!state.reclaimable());
    }

    #[test]
    fn final_size_is_immutable() {
        let mut state = StreamLifecycle::default();
        state.receive_fin(10, false).unwrap();
        assert!(matches!(
            state.receive_fin(11, false),
            Err(ProtocolError::FinalSizeChanged { .. })
        ));
    }

    #[test]
    fn duplicate_fin_keeps_the_same_final_size_and_state() {
        let mut state = StreamLifecycle::default();
        state.receive_fin(6, true).unwrap();
        assert_eq!(state.receive, DirectionState::Finished { final_size: 6 });
        // A retransmitted FIN carrying the same final size settles silently.
        state.receive_fin(6, true).unwrap();
        state.receive_fin(6, false).unwrap();
        assert_eq!(state.receive, DirectionState::Finished { final_size: 6 });
        // A duplicate FIN with a different final size is still a violation.
        assert!(matches!(
            state.receive_fin(7, false),
            Err(ProtocolError::FinalSizeChanged { .. })
        ));
    }

    #[test]
    fn receive_reset_does_not_overwrite_finished_delivery() {
        let mut state = StreamLifecycle::default();
        state.receive_fin(5, true).unwrap();
        state.reset_receive(9, 5).unwrap();
        assert_eq!(state.receive, DirectionState::Finished { final_size: 5 });
        // A reset that contradicts the finished final size is rejected.
        assert!(matches!(
            state.reset_receive(9, 6),
            Err(ProtocolError::FinalSizeChanged { .. })
        ));
    }

    #[test]
    fn fin_after_receive_reset_is_swallowed() {
        let mut state = StreamLifecycle::default();
        state.reset_receive(3, 8).unwrap();
        state.receive_fin(8, false).unwrap();
        assert!(matches!(
            state.receive,
            DirectionState::Reset { code: 3, final_size: 8 }
        ));
        assert!(matches!(
            state.receive_fin(9, false),
            Err(ProtocolError::FinalSizeChanged { .. })
        ));
    }

    #[test]
    fn late_fin_ack_after_send_reset_does_not_change_terminal_state() {
        let mut state = StreamLifecycle::default();
        state.queue_fin(4).unwrap();
        state.mark_fin_sent().unwrap();
        state.reset_send(2, 4).unwrap();
        state.mark_fin_acked().unwrap();
        assert_eq!(state.send, DirectionState::Reset { code: 2, final_size: 4 });
    }

    #[test]
    fn reset_send_rejects_final_size_smaller_than_advertised_fin() {
        let mut state = StreamLifecycle::default();
        state.queue_fin(10).unwrap();
        assert!(matches!(
            state.reset_send(1, 9),
            Err(ProtocolError::FinalSizeChanged { .. })
        ));
    }

    #[test]
    fn one_direction_terminal_keeps_the_other_open() {
        let mut state = StreamLifecycle::default();
        state.reset_send(1, 0).unwrap();
        assert!(state.send.terminal());
        assert_eq!(state.receive, DirectionState::Open);
        assert!(!state.reclaimable());
        state.reset_receive(2, 0).unwrap();
        assert!(state.reclaimable());
    }

    #[test]
    fn duplicate_reset_is_idempotent() {
        let mut state = StreamLifecycle::default();
        state.reset_receive(4, 12).unwrap();
        state.reset_receive(4, 12).unwrap();
        assert_eq!(
            state.receive,
            DirectionState::Reset {
                code: 4,
                final_size: 12
            }
        );
    }
}

