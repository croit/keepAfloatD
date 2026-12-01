//! #58: bridge stable OpenRaft append results to the authenticated wire format.
use crate::raft::types::TypeConfig;
use openraft::alias::LogIdOf;
use openraft::error::{NetworkError, RPCError};
use openraft::raft::{AppendEntriesRequest, AppendEntriesResponse, AppendError, AppendResult};

pub(super) fn last_log_id(
    request: &AppendEntriesRequest<TypeConfig>,
) -> Option<LogIdOf<TypeConfig>> {
    request
        .entries
        .last()
        .map(|entry| entry.log_id)
        .or(request.prev_log_id)
}

pub(super) fn decode_reply(
    request: &AppendEntriesRequest<TypeConfig>,
    response: AppendEntriesResponse<TypeConfig>,
) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
    let malformed =
        |message: &str| RPCError::Network(NetworkError::from_string(message.to_owned()));
    Ok(match response {
        AppendEntriesResponse::Success => Ok(last_log_id(request)),
        AppendEntriesResponse::PartialSuccess(ack) => {
            // #58: authenticated peers still cannot acknowledge unsent history.
            if ack != request.prev_log_id
                && !request
                    .entries
                    .iter()
                    .any(|entry| Some(entry.log_id) == ack)
            {
                return Err(malformed("append reply acknowledges an unsent log"));
            }
            Ok(ack)
        }
        AppendEntriesResponse::Conflict => Err(AppendError::Conflict {
            log_id: request
                .prev_log_id
                .ok_or_else(|| malformed("append conflict has no previous log to backtrack"))?,
            hint: None,
        }),
        AppendEntriesResponse::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
    })
}

pub(super) fn encode_reply(
    result: AppendResult<TypeConfig>,
    sent_tail: Option<LogIdOf<TypeConfig>>,
) -> AppendEntriesResponse<TypeConfig> {
    match result {
        Ok(accepted) if accepted == sent_tail => AppendEntriesResponse::Success,
        Ok(accepted) => AppendEntriesResponse::PartialSuccess(accepted),
        Err(AppendError::Conflict { .. }) => AppendEntriesResponse::Conflict,
        Err(AppendError::HigherVote(vote)) => AppendEntriesResponse::HigherVote(vote),
    }
}

#[cfg(test)]
mod tests {
    use super::{decode_reply, encode_reply, last_log_id};
    use crate::raft::types::{TypeConfig, test_replica};
    use openraft::EntryPayload;
    use openraft::alias::{EntryOf, LogIdOf, VoteOf};
    use openraft::raft::{AppendEntriesRequest, AppendEntriesResponse, AppendError, ConflictHint};

    fn log(index: u64) -> LogIdOf<TypeConfig> {
        openraft::testing::log_id::<TypeConfig>(2, test_replica(1), index)
    }

    fn request() -> AppendEntriesRequest<TypeConfig> {
        AppendEntriesRequest {
            vote: VoteOf::<TypeConfig>::new_committed(2, test_replica(1)),
            prev_log_id: Some(log(3)),
            entries: vec![
                EntryOf::<TypeConfig> {
                    log_id: log(4),
                    payload: EntryPayload::Blank,
                },
                EntryOf::<TypeConfig> {
                    log_id: log(5),
                    payload: EntryPayload::Blank,
                },
            ],
            leader_commit: Some(log(3)),
        }
    }

    #[test]
    fn success_acknowledges_only_the_sent_tail_or_heartbeat_boundary() {
        let mut req = request();
        assert_eq!(
            decode_reply(&req, AppendEntriesResponse::Success).unwrap(),
            Ok(Some(log(5)))
        );
        req.entries.clear();
        assert_eq!(
            decode_reply(&req, AppendEntriesResponse::Success).unwrap(),
            Ok(Some(log(3)))
        );
        req.prev_log_id = None;
        assert_eq!(
            decode_reply(&req, AppendEntriesResponse::Success).unwrap(),
            Ok(None)
        );
    }

    #[test]
    fn partial_acknowledgements_preserve_the_exact_accepted_prefix() {
        let req = request();
        for ack in [Some(log(3)), Some(log(4)), Some(log(5))] {
            let wire = encode_reply(Ok(ack), last_log_id(&req));
            assert_eq!(decode_reply(&req, wire).unwrap(), Ok(ack));
        }
        let mut req = req;
        req.prev_log_id = None;
        let wire = encode_reply(Ok(None), last_log_id(&req));
        assert_eq!(decode_reply(&req, wire).unwrap(), Ok(None));
    }

    #[test]
    fn partial_reply_cannot_acknowledge_unsent_or_different_history() {
        let req = request();
        let different = openraft::testing::log_id::<TypeConfig>(3, test_replica(2), 4);
        for ack in [None, Some(log(2)), Some(log(6)), Some(different)] {
            assert!(decode_reply(&req, AppendEntriesResponse::PartialSuccess(ack)).is_err());
        }
    }

    #[test]
    fn conflict_without_a_previous_log_is_an_error_not_a_panic() {
        let mut req = request();
        req.prev_log_id = None;
        assert!(decode_reply(&req, AppendEntriesResponse::Conflict).is_err());
    }

    #[test]
    fn conflict_and_higher_vote_keep_the_existing_wire_variants() {
        let req = request();
        let conflict = Err(AppendError::Conflict {
            log_id: log(3),
            hint: Some(ConflictHint::new(vec![log(1)])),
        });
        let wire = encode_reply(conflict, last_log_id(&req));
        assert_eq!(serde_json::to_string(&wire).unwrap(), "\"Conflict\"");
        assert_eq!(
            decode_reply(&req, wire).unwrap(),
            Err(AppendError::Conflict {
                log_id: log(3),
                hint: None
            })
        );
        let higher = VoteOf::<TypeConfig>::new_committed(3, test_replica(2));
        let wire = encode_reply(Err(AppendError::HigherVote(higher)), last_log_id(&req));
        assert!(matches!(wire, AppendEntriesResponse::HigherVote(vote) if vote == higher));
        assert_eq!(
            decode_reply(&req, wire).unwrap(),
            Err(AppendError::HigherVote(higher))
        );
    }

    #[test]
    fn complete_success_keeps_the_existing_serialized_response() {
        assert_eq!(
            serde_json::to_string(&encode_reply(Ok(Some(log(5))), Some(log(5)))).unwrap(),
            "\"Success\""
        );
        assert_eq!(
            serde_json::to_string(&encode_reply(Ok(Some(log(4))), Some(log(5)))).unwrap(),
            serde_json::to_string(&AppendEntriesResponse::<TypeConfig>::PartialSuccess(Some(
                log(4)
            )))
            .unwrap()
        );
    }
}
