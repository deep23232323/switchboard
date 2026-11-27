# Decisions

Built the shared inbox with MongoDB as durable state, Redis for sessions, coordination, rate limiting and event fan-out, and a leased Pigeon outbox so replies survive crashes and duplicate requests. Webhooks verify HMACs against raw bodies and write MongoDB before acknowledging. Claims use a unique workspace/contact document and atomic assignment.

The frontend supports workspace switching, inbox pagination, conversation threads, reply sending, claim/close/reopen actions, and reconnecting WebSockets.

Cut end-to-end encrypted notes, Elasticsearch search, and billing to fit the build round. Agents and admins use the same operational permissions. Outbound replies are retried for up to the implementation's fixed attempt window; persistent provider failures may eventually transition to failed. WebSocket replay is backed by Mongo event sequence records and Redis pub/sub.

Known issues: event publication and Mongo event insertion are not one distributed transaction, so a process may allocate/recover an event differently in a narrow crash window. Cursor pagination currently favors correctness over a specialized ObjectId cursor optimization. The local Windows harness needed a `cmd.exe` process-launch fallback because the provided harness otherwise assumes Unix `sh`.
