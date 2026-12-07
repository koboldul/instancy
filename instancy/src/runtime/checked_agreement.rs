//! Finite checked-run agreement. Transport validates identities and aggregates
//! distinct channel delivery proofs before submitting per-peer events.

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Vote {
    Ready,
    Yes,
    Receipt,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct MemberState {
    vote: Option<Vote>,
    inbound_sealed: bool,
    outbound_acknowledged: bool,
    closed: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Failure {
    Workers,
    Caller,
    OutputDropped,
    Cancelled,
    Transport,
    Deadline,
    Cleanup,
    PeerRefused { peer: usize, code: u16 },
    PeerDisconnected { peer: usize },
    InvalidPeer { peer: usize },
    InvalidVote { peer: usize },
    InvalidLocalTransition,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Event {
    WorkersSucceeded,
    WorkersFailed,
    OutputsDrained,
    OutputDropped,
    CallerAccepted,
    CallerRefused,
    InboundSealed(usize),
    OutboundAcknowledged(usize),
    PeerVote { peer: usize, vote: Vote },
    PeerRefused { peer: usize, code: u16 },
    PeerClosed(usize),
    FinalWritesFlushed,
    Cancelled,
    TransportFailed,
    Deadline,
    CleanupJoined { successful: bool },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Action {
    Broadcast(Vote),
    BroadcastRefusal(Failure),
    DrainAndJoin,
    AbortAndJoin,
}

pub(super) struct Agreement {
    members: Box<[MemberState]>,
    workers_succeeded: bool,
    outputs_drained: bool,
    caller_accepted: bool,
    local_vote: Option<Vote>,
    final_writes_flushed: bool,
    failure: Option<Failure>,
    refusal_announced: bool,
    cleanup_started: bool,
    cleanup_joined: bool,
}

impl Agreement {
    pub(super) fn storage_bytes(members: usize) -> Option<usize> {
        std::alloc::Layout::array::<MemberState>(members)
            .ok()
            .map(|layout| layout.size())
    }

    /// The caller charges this storage and the machine before allocating them.
    pub(super) fn new(mut members: Box<[MemberState]>) -> Self {
        members.fill(MemberState::default());
        Self {
            members,
            workers_succeeded: false,
            outputs_drained: false,
            caller_accepted: false,
            local_vote: None,
            final_writes_flushed: false,
            failure: None,
            refusal_announced: false,
            cleanup_started: false,
            cleanup_joined: false,
        }
    }

    pub(super) fn on_event(&mut self, event: Event) {
        match event {
            Event::WorkersSucceeded => self.workers_succeeded = true,
            Event::OutputsDrained => self.outputs_drained = true,
            Event::CallerAccepted => self.caller_accepted = true,
            Event::WorkersFailed => self.refuse(Failure::Workers),
            Event::CallerRefused => self.refuse(Failure::Caller),
            Event::OutputDropped => self.refuse(Failure::OutputDropped),
            Event::Cancelled => self.refuse(Failure::Cancelled),
            Event::TransportFailed => self.refuse(Failure::Transport),
            Event::Deadline => self.refuse(Failure::Deadline),
            Event::InboundSealed(peer) => {
                if let Some(member) = self.member_mut(peer) {
                    member.inbound_sealed = true;
                }
            }
            Event::OutboundAcknowledged(peer) => {
                if let Some(member) = self.member_mut(peer) {
                    member.outbound_acknowledged = true;
                }
            }
            Event::PeerVote { peer, vote } => self.peer_vote(peer, vote),
            Event::PeerRefused { peer, code } => {
                if self.member_mut(peer).is_some() {
                    self.refuse(Failure::PeerRefused { peer, code });
                }
            }
            Event::PeerClosed(peer) => self.peer_closed(peer),
            Event::FinalWritesFlushed => {
                if self.local_vote == Some(Vote::Receipt) {
                    self.final_writes_flushed = true;
                } else {
                    self.refuse(Failure::InvalidLocalTransition);
                }
            }
            Event::CleanupJoined { successful } => {
                if !self.cleanup_started {
                    self.refuse(Failure::InvalidLocalTransition);
                } else {
                    self.cleanup_joined = true;
                    if !successful {
                        self.refuse(Failure::Cleanup);
                    }
                }
            }
        }
    }

    /// Execute each action and report its failure before requesting the next.
    pub(super) fn next_action(&mut self) -> Option<Action> {
        if self.cleanup_joined {
            return None;
        }
        if let Some(failure) = self.failure {
            if !self.refusal_announced {
                self.refusal_announced = true;
                return Some(Action::BroadcastRefusal(failure));
            }
            if !self.cleanup_started {
                self.cleanup_started = true;
                return Some(Action::AbortAndJoin);
            }
            return None;
        }
        match self.local_vote {
            None if self.locally_ready() => {
                self.local_vote = Some(Vote::Ready);
                Some(Action::Broadcast(Vote::Ready))
            }
            Some(Vote::Ready) if self.all_voted(Vote::Ready) => {
                self.local_vote = Some(Vote::Yes);
                Some(Action::Broadcast(Vote::Yes))
            }
            Some(Vote::Yes) if self.all_voted(Vote::Yes) => {
                self.local_vote = Some(Vote::Receipt);
                Some(Action::Broadcast(Vote::Receipt))
            }
            Some(Vote::Receipt)
                if self.all_voted(Vote::Receipt)
                    && self.final_writes_flushed
                    && !self.cleanup_started =>
            {
                self.cleanup_started = true;
                Some(Action::DrainAndJoin)
            }
            _ => None,
        }
    }

    pub(super) fn outcome(&self) -> Option<Result<(), Failure>> {
        self.cleanup_joined
            .then_some(self.failure.map_or(Ok(()), Err))
    }

    pub(super) fn failure(&self) -> Option<Failure> {
        self.failure
    }

    fn refuse(&mut self, failure: Failure) {
        if self.failure.is_none() {
            self.failure = Some(failure);
        }
    }

    fn member_mut(&mut self, peer: usize) -> Option<&mut MemberState> {
        if peer >= self.members.len() {
            self.refuse(Failure::InvalidPeer { peer });
            return None;
        }
        self.members.get_mut(peer)
    }

    fn locally_ready(&self) -> bool {
        self.workers_succeeded
            && self.outputs_drained
            && self.caller_accepted
            && self
                .members
                .iter()
                .all(|member| member.inbound_sealed && member.outbound_acknowledged)
    }

    fn all_voted(&self, vote: Vote) -> bool {
        self.members.iter().all(|member| member.vote >= Some(vote))
    }

    fn peer_vote(&mut self, peer: usize, vote: Vote) {
        let local_prerequisite = match vote {
            Vote::Ready => true,
            Vote::Yes => self.local_vote >= Some(Vote::Ready),
            Vote::Receipt => self.local_vote >= Some(Vote::Yes),
        };
        let Some(member) = self.member_mut(peer) else {
            return;
        };
        if member.vote >= Some(vote) {
            return;
        }
        let ordered = matches!(
            (member.vote, vote),
            (None, Vote::Ready) | (Some(Vote::Ready), Vote::Yes) | (Some(Vote::Yes), Vote::Receipt)
        );
        if !local_prerequisite || !ordered || member.closed {
            self.refuse(Failure::InvalidVote { peer });
            return;
        }
        member.vote = Some(vote);
    }

    fn peer_closed(&mut self, peer: usize) {
        let local_receipt = self.local_vote == Some(Vote::Receipt);
        let Some(member) = self.member_mut(peer) else {
            return;
        };
        member.closed = true;
        if !local_receipt
            || member.vote != Some(Vote::Receipt)
            || !member.inbound_sealed
            || !member.outbound_acknowledged
        {
            self.refuse(Failure::PeerDisconnected { peer });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn machine(peers: usize) -> Agreement {
        Agreement::new(vec![MemberState::default(); peers].into_boxed_slice())
    }

    fn local_acceptance(machine: &mut Agreement) {
        machine.on_event(Event::WorkersSucceeded);
        machine.on_event(Event::OutputsDrained);
        machine.on_event(Event::CallerAccepted);
        for peer in 0..machine.members.len() {
            machine.on_event(Event::InboundSealed(peer));
            machine.on_event(Event::OutboundAcknowledged(peer));
        }
    }

    fn vote(machine: &mut Agreement, peer: usize, vote: Vote) {
        machine.on_event(Event::PeerVote { peer, vote });
    }

    #[test]
    fn quiet_peer_refusal_vetoes_completed_local_work() {
        let mut machine = machine(1);
        local_acceptance(&mut machine);
        assert_eq!(machine.next_action(), Some(Action::Broadcast(Vote::Ready)));
        assert_eq!(machine.next_action(), None);
        assert_eq!(machine.outcome(), None);

        machine.on_event(Event::PeerRefused { peer: 0, code: 7 });
        let failure = Failure::PeerRefused { peer: 0, code: 7 };
        assert_eq!(
            machine.next_action(),
            Some(Action::BroadcastRefusal(failure))
        );
        assert_eq!(machine.next_action(), Some(Action::AbortAndJoin));
        assert_eq!(machine.outcome(), None);
        machine.on_event(Event::CleanupJoined { successful: true });
        assert_eq!(machine.outcome(), Some(Err(failure)));
    }

    #[test]
    fn success_requires_delivery_flush_and_joined_cleanup() {
        let mut machine = machine(1);
        machine.on_event(Event::WorkersSucceeded);
        machine.on_event(Event::OutputsDrained);
        machine.on_event(Event::CallerAccepted);
        vote(&mut machine, 0, Vote::Ready);
        machine.on_event(Event::InboundSealed(0));
        assert_eq!(machine.next_action(), None);
        machine.on_event(Event::OutboundAcknowledged(0));
        assert_eq!(machine.next_action(), Some(Action::Broadcast(Vote::Ready)));
        assert_eq!(machine.next_action(), Some(Action::Broadcast(Vote::Yes)));
        vote(&mut machine, 0, Vote::Yes);
        assert_eq!(
            machine.next_action(),
            Some(Action::Broadcast(Vote::Receipt))
        );
        vote(&mut machine, 0, Vote::Receipt);
        assert_eq!(machine.next_action(), None);
        machine.on_event(Event::FinalWritesFlushed);
        assert_eq!(machine.next_action(), Some(Action::DrainAndJoin));
        assert_eq!(machine.outcome(), None);
        machine.on_event(Event::CleanupJoined { successful: true });
        assert_eq!(machine.outcome(), Some(Ok(())));
    }

    #[test]
    fn duplicate_votes_do_not_replace_a_missing_member() {
        let mut machine = machine(2);
        local_acceptance(&mut machine);
        assert_eq!(machine.next_action(), Some(Action::Broadcast(Vote::Ready)));
        vote(&mut machine, 0, Vote::Ready);
        vote(&mut machine, 0, Vote::Ready);
        assert_eq!(machine.next_action(), None);
        vote(&mut machine, 1, Vote::Ready);
        assert_eq!(machine.next_action(), Some(Action::Broadcast(Vote::Yes)));
        vote(&mut machine, 0, Vote::Yes);
        vote(&mut machine, 0, Vote::Yes);
        assert_eq!(machine.next_action(), None);
        vote(&mut machine, 0, Vote::Receipt);
        assert_eq!(machine.next_action(), None);
        vote(&mut machine, 1, Vote::Yes);
        assert_eq!(
            machine.next_action(),
            Some(Action::Broadcast(Vote::Receipt))
        );
        vote(&mut machine, 0, Vote::Receipt);
        machine.on_event(Event::FinalWritesFlushed);
        assert_eq!(machine.next_action(), None);
        assert_eq!(machine.outcome(), None);
    }

    #[test]
    fn invalid_order_or_unknown_member_never_advances_agreement() {
        let mut unordered = machine(1);
        local_acceptance(&mut unordered);
        assert_eq!(
            unordered.next_action(),
            Some(Action::Broadcast(Vote::Ready))
        );
        vote(&mut unordered, 0, Vote::Yes);
        assert_eq!(unordered.failure(), Some(Failure::InvalidVote { peer: 0 }));

        let mut unknown = machine(1);
        unknown.on_event(Event::PeerRefused { peer: 1, code: 0 });
        assert_eq!(unknown.failure(), Some(Failure::InvalidPeer { peer: 1 }));
    }

    #[test]
    fn late_caller_failure_and_cancellation_remain_sticky() {
        let mut caller = machine(0);
        caller.on_event(Event::WorkersSucceeded);
        caller.on_event(Event::OutputsDrained);
        assert_eq!(caller.next_action(), None);
        caller.on_event(Event::CallerRefused);
        caller.on_event(Event::CallerAccepted);
        assert_eq!(caller.failure(), Some(Failure::Caller));

        let mut cancelled = machine(1);
        cancelled.on_event(Event::Cancelled);
        local_acceptance(&mut cancelled);
        vote(&mut cancelled, 0, Vote::Ready);
        assert_eq!(
            cancelled.next_action(),
            Some(Action::BroadcastRefusal(Failure::Cancelled))
        );
        assert_eq!(cancelled.next_action(), Some(Action::AbortAndJoin));
        cancelled.on_event(Event::CleanupJoined { successful: false });
        assert_eq!(cancelled.outcome(), Some(Err(Failure::Cancelled)));
    }

    #[test]
    fn premature_close_and_unrequested_cleanup_cannot_succeed() {
        let mut closed = machine(1);
        local_acceptance(&mut closed);
        assert_eq!(closed.next_action(), Some(Action::Broadcast(Vote::Ready)));
        vote(&mut closed, 0, Vote::Ready);
        closed.on_event(Event::PeerClosed(0));
        assert_eq!(
            closed.failure(),
            Some(Failure::PeerDisconnected { peer: 0 })
        );

        let mut cleanup = machine(0);
        cleanup.on_event(Event::CleanupJoined { successful: true });
        assert_eq!(cleanup.outcome(), None);
        assert_eq!(cleanup.failure(), Some(Failure::InvalidLocalTransition));
    }

    #[test]
    fn even_a_single_member_run_requires_positive_local_work_and_cleanup() {
        let mut machine = machine(0);
        local_acceptance(&mut machine);
        for phase in [Vote::Ready, Vote::Yes, Vote::Receipt] {
            assert_eq!(machine.next_action(), Some(Action::Broadcast(phase)));
        }
        machine.on_event(Event::FinalWritesFlushed);
        assert_eq!(machine.next_action(), Some(Action::DrainAndJoin));
        machine.on_event(Event::CleanupJoined { successful: false });
        assert_eq!(machine.outcome(), Some(Err(Failure::Cleanup)));
    }
}
