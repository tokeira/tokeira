# Worker versioning transport implementation

- [x] 1. Apply the default Worker Versioning refusals after admission.
  - DONE. The five versioning handlers use `refuse_after_admission` and
    the typed errors in `grpc/errors.rs`. The wire tests check both
    messages, the empty reason and authorization order.
  - _Requirements: 1.1–1.4_
- [x] 2. Return the deprecated Deployment response independently of
  Worker Deployment routing.
  - DONE. All five handlers return the same `UNIMPLEMENTED` message.
    `deployment_handlers_return_unimplemented_messages` checks each RPC.
  - _Requirements: 1.1, 1.2, 1.4_
- [x] 3. Handle worker shutdown independently of versioning gates.
  - DONE. Shutdown targets sticky delivery and outstanding polls.
    Poller history tests distinguish shutdown from cancellation of a
    single request.
  - _Requirements: 2.1–2.3_
