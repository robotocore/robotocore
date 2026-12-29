# Changelog

This file follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Robotocore releases historically use CalVer (`YYYY.M.D[.N]`) and now carry
semver majors; pushes to `main` auto-tag and publish versioned + `:latest`
Docker images. Each release gets a top-level section here; the project
source of truth for the maintenance policy is [`CLAUDE.md`](CLAUDE.md)
under *Changelog discipline*.

## Unreleased

### Added

- **Step Functions runs `aws-sdk:<service>:<action>` and `batch:submitJob.sync`
  Task states.** Executions that started with an SDK service integration
  used to fail on the first Task ("Unknown SDK integration"). A Task whose
  `Resource` is `arn:aws:states:::aws-sdk:<service>:<action>` now calls the
  emulator's own handler for `s3` (`getObject`, `putObject`, `headObject`,
  `deleteObject`), `cloudwatch`, `batch` and `sfn`, with PascalCase
  parameters and results, and a service failure raises the
  `<Service>.<Code>Exception` error a `Catch` matches on
  (`S3.NoSuchKeyException`). `batch:submitJob.sync` submits the job and polls
  `DescribeJobs` until it is `SUCCEEDED` (the job description is the output)
  or `FAILED` (`States.TaskFailed`). `TimeoutSeconds` / `TimeoutSecondsPath`
  raise `States.Timeout`, and intrinsic functions (`States.Format`,
  `States.StringToJson`, `States.Array*`, `States.Hash`, ...) evaluate in
  `Parameters` / `ResultSelector` instead of resolving to null. Two
  interpreter fixes ride along: `ResultPath` merges into the state's input
  rather than the `Parameters` payload (so `ResultPath: null` passes the
  original input on), and a state with `End: true` follows a matching
  `Catch`'s `Next`.
- **`/_robotocore/ses/messages` lets tests inspect and delete sent SES email.**
  The python twin's `/_robotocore/ses/messages` never made the 2.0 port,
  and the SES backend kept only a sent counter, so tests had no way to
  check what an app sent. `SendRawEmail` now records the decoded MIME as
  `RawData`, taking the raw `From:` header value as `Source` when the
  request omits it or supplies a blank value. `SendEmail` records `Destination`,
  `Subject` and `Body` (`{text_part, html_part}`), and `SendTemplatedEmail` records
  `Destination` / `Template` / `TemplateData`. The response body and the
  optional `id` / `email` filters follow LocalStack's `/_aws/ses`, so
  suites moving from LocalStack only change the URL. A filter matches
  when absent, empty or equal. `Timestamp` uses UTC to whole seconds with
  no timezone suffix. `DELETE` drops one `id` or clears all.
- **Lambda runtimes move onto a manifest and a full lifecycle gate.**
  `crates/lambda/runtime_manifest.json` (33 rows, verified against the
  AWS docs) drives the runtime table via a new `runtime_manifest.rs`,
  so names, versions and handler shapes stop drifting from prose.
  `CreateFunction` validates the runtime against the manifest before
  minting (invalid names answer `InvalidParameterValueException`
  instead of minting a function the executor can't run) and
  `UpdateFunctionConfiguration` gates the same way on the merged
  state. Unknown-runtime functions are never dropped by snapshot
  round-trips. Two knobs cover the shell: `ROBOTO_LAMBDA_LIFECYCLE`
  pins update tempo for replay suites, and
  `ROBOTO_LAMBDA_MISSING_RUNTIME` chooses whether a missing runtime
  answers the honest "not carried" error. The new
  `tests/runtime_matrix/` suite runs every manifest row against its
  real executor (host toolchains + the packaged java-and-dotnet
  image), and the CI `runtime-matrix` lane fails unless every row is
  covered.
- **`ENFORCE_IAM=1` request enforcement is ported to the Rust gateway.**
  The python twin's `gateway/iam_middleware.py` never made the 2.0 port:
  the IAM-enforcement compat suite could only skip (the runtime-config
  endpoint 403s without `ENABLE_CONFIG_UPDATES=1`, and with it on, every
  `ENFORCE_IAM` write answered 400 because `CONSUMED_SETTINGS` was empty —
  nothing in the gateway read it). The new `core::iam_enforcement` module
  wires the toggle to the existing policy evaluator: when on, requests for
  an enforcing service are evaluated against the principal's identity
  policies (IAM user found by access key: inline + attached, plus every
  group's inline + attached); anything but an explicit Allow answers 403
  `AccessDenied` in the service's wire protocol (`AccessDeniedException`
  for JSON services, the XML `ErrorResponse` shape otherwise). IAM and STS
  stay exempt (bootstrap deadlock). S3 requests resolve to named actions
  through the python `_detect_rest_operation` table (sub-resource queries
  included) — so `Deny s3:DeleteBucket` beside `Allow s3:*` bites and an
  `Allow s3:PutObject` grants nothing else; other REST services degrade to
  `service:*`, python parity. Assumed-role session credentials are denied
  (STS issues a canned session key and keeps no per-session registry — the
  python middleware's STS session store is not ported). The twin's
  parity/nightly lanes now boot with `ENABLE_CONFIG_UPDATES=1` so the suite
  runs in CI instead of silently skipping, and PR CI runs the enforcement
  file as a gate; it runs SEQUENTIALLY, never inside a shared-server
  shard — a mid-run ON window would implicitly deny every other worker's
  default-account requests (`enforce_iam_toggle` marker).
- **Two expectation-free semantic oracles, a fuzz rig, an assertion
  auditor and a terraform drift check** — the twin is no longer only
  compared against recorded expectations of itself. (1)
  `tests/metamorphic/`: relation-based tests — put=exact round-trip over
  a body corpus, ranged GET = slice of the full GET (random + suffix
  ranges), v1/v2/versions listing agreement, pagination = full listing,
  and full-script cross-account replay equivalence under a response
  canonicalizer. (2) `scripts/differential_moto.py`: runs identical
  corpora against the twin and an in-process moto 5.x server and diffs
  canonicalized responses; recorded divergences live in
  `scripts/differential_known_diffs.json` with reasons, anything new
  exits 1. (3) Hypothesis stateful machines for SQS (random
  send/receive/delete: no double delivery, no resurrection) and S3
  (listing always equals history). (4)
  `scripts/audit_assertions.py`: inverse mutation — perturbs expected
  literals in sampled tests and flags any that still pass. (5)
  `make drift`: terraform applies every IaC stack to the twin and the
  plan must show no drift — the provider's refresh logic is the oracle.
  Each oracle is wired into the compat shard, the nightly or its own
  make target; findings found by their first runs are fixed below.
- **A branch-by-branch semantic audit against moto 5.x for SQS, S3,
  DynamoDB and IAM** is checked in under `docs/semantic-audit-2026-11-06/`
  (37 file:line-precise divergences; the fixed ones are struck as
  fixed-in-this-branch, the rest are the open fidelity backlog).
### Fixed

- **S3 `HeadBucket` returns `x-amz-bucket-region` again.** The 2.0 handler
  answered a bare 200, so SDK region discovery (the .NET and Java
  `BucketRegionDetector`, boto3's `BucketRegion`) got no region for an
  existing bucket. The Python line returned it through moto. The header now
  carries the bucket's own region (its `LocationConstraint`, or `us-east-1`).

- **Kinesis: create-duplicate answers the bare stream name.** moto's
  create_stream raises `ResourceInUseError(stream_name)` whose
  message is the raw stream name alone (models.py:607-608,
  exceptions.py:9-11) — the twin's sentence appendage
  ("…under account … already exists.") rode it. The shard-iterator
  mint format and the ExclusiveStartStreamName bootstrap 500 stay
  on the record rows (round: the iterator mint is the [awscall]
  class — real-AWS iterators are opaque, the twin's JSON blob
  round-trips state; the ExclusiveStart 500 is the [oracledefect]
  fork crash).

- **STS: the assumed-role Identity rides the role's persisted Id and
  the Expiration honors DurationSeconds.** moto's AssumedRole.user_id
  resolves the role through the iam backend (sts models.py:55-61 —
  `get_role_by_arn(...).id` + `:session`, a random AROA fallback when
  the role does not exist): the twin stamped a flat `AROA<account>`
  mint, so the carried GetCallerIdentity answer never matched its own
  IAM RoleId. `Expiration = now + duration` replaces the flat
  +12-hour horizon (sts models.py:46; census S7: a 900s request
  answered a 3600 expiry). GetSessionToken rides the fork's
  example-credentials constants and the 43200 default window
  (sts/responses.py:24-44).

- **KMS: the key/grant member renders ride the fork's wire
  nulls.** The fork's KMS handlers return json-dumped strings
  verbatim (core/responses.py:470-472 — no model serializer runs on
  its old-style responses), so unset members ride the wire as
  `null` and vanish inside botocore's JSON parser
  (parsers.py:704-708): KeyMetadata's `MultiRegion: null`
  (models.py:285, the nothing-requested default) and the bare
  grant rows' `Name`/`RetiringPrincipal` nulls (census K5/K9). The
  twin omits those members outright — post-parse equal to the
  fork, raw-wise byte-safe for the SDK. Describe also renders only
  `DeletionDate` for a PendingDeletion key (models.py:280-296) and
  the schedule arm's row carries no `PendingWindowInDays`
  (census K10). The [oracledefect] K4/K6/K8 ghost-key rows keep
  the twin's sane 400 (the fork 500s on a missing key); the
  GrantId/GrantToken mints keep the twin's real-AWS-closer length
  ([awscall] — don't regress).

- **IAM: the role-family wordings and member shapes ride the fork.**
  get_role's ghost wording is "Role {name} not found"
  (models.py:2191) — the twin's real-AWS "The role with name …"
  text rode it; get_role_policy's missing-policy row answers
  "Policy Document {p} not attached to role {r}"
  (models.py:2243-2245); list_access_keys renders ONLY
  `AccessKeyMetadata` (responses.py:765-768 — the generated-model
  serializer drops UserName and there is no IsTruncated member —
  live-pinned) and list_role_tags rides the fork's MaxItems/Marker
  pagination (rows sort by tag key, the slice + next-Marker
  arithmetic at models.py:2304-2318, rendered Tags + Marker +
  IsTruncated per responses.py:1014-1032). The
  user-family rows keep the real-AWS-faithful AIDA/AKIA ID mint
  where moto mints lowercase ids ([awscall] — don't regress).

- **DynamoDB: the batch statement rows ride the fork's literal
  shapes.** moto's batch_execute_statement validates every statement
  before execution and answers the misses as batch rows: a ghost
  table carries Code `ResourceNotFound` / bare "Requested resource
  not found" and a SELECT that does not pin every key attribute in
  the WHERE carries Code `ValidationError` with the row's
  `TableName` member (models/__init__.py:927-946, live-pinned
  twice) — the twin surfed its own error envelopes there. The
  success rows now carry ONLY the `TableName` member (the fork's
  rows never carry Items on SELECT or part rows, live-pinned on
  INSERT/UPDATE/DELETE + a pk-pinned SELECT).

- **DynamoDB: the transaction catch-all collects the ghost-table
  rows on the Delete/ConditionCheck arms.** The fork's per-arm
  structure routes the Delete/ConditionCheck ghost-table misses into
  the transaction's catch-all — `TransactionCanceledException` with
  one `CancellationReasons` entry per row (`Code:
  ResourceNotFoundException`, `Message:` werkzeug's HTTPException
  string `400 Bad Request: {"__type":
  "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException",
  "message": "Requested resource not found"}` — the catch-all at
  models/__init__.py:708-710 collects `str(e)`, and a JsonRESTError's
  string is the JSON envelope it carries) — while Put/Update on a
  ghost raise directly from the validation phase; the twin answered
  the plain envelope for every arm. The Put/Update wording carries
  the recorded [awscall] suffix (real-AWS "…: Table: <name> not
  found", don't regress).

- **DynamoDB: the error `__type` carries the service namespace on the
  prefixed families.** moto's ERROR_TYPE_PREFIX
  `com.amazonaws.dynamodb.v20120810#` rides the MockValidation family
  (the "1 validation error detected" roster, KeyIsEmptyString,
  ItemSize, TransactWriteSingleOp) and the eight bare-literal
  Resource* / Stream* classes (exceptions.py:7-40, 205-260, the
  ResourceInUse construction) — but NOT the bare
  ValidationException / SerializationException / InvalidConversion
  classes (exceptions.py:380-401: table.py's N-conversion legs —
  "The parameter cannot be converted to a numeric value",
  "Number overflow.", "Number underflow.", "Null attribute value
  types must have the value of true", "NUMBER_VALUE cannot be
  converted to String"). The twin's writer namespaces by that raise-
  class split (the put_item N-families the reviewer refuted stay
  bare). The batch_execute_statement per-row codes strip the
  envelope's prefix — moto's rows carry bare literal codes
  (models/__init__.py:935,945) and never the namespace.

- **S3: the multipart-uploads render + the NoSuchUpload wording.**
  list_multipart_uploads drops the NextKeyMarker/NextUploadIdMarker
  pair it emitted on every shape — the fork's arm does not paginate
  and renders only the empty KeyMarker/UploadIdMarker pair
  (responses.py:728-735); the four NoSuchUpload raises that carried
  the variant "The specified multipart upload does not exist (upload
  might have been aborted or completed)" adopt the fork's single
  constant "The specified upload does not exist. The upload ID may
  be invalid, or the upload may have been aborted or completed."
  (exceptions.py:350-356); the arm filters its in-flight rows by the
  `prefix` param before the sort (responses.py:700-704) — the twin
  answered unfiltered (round-1 review finding).

- **Events: the same-name tag pick is deterministic.** moto's
  list_tags_for_resource scans the bus registries in creation order —
  the twin's rule map rode HashMap order, so same-named rules on two
  buses picked nondeterministically across processes; the pick now
  mirrors creation order via the #538 bus stamps (the earlier bus's
  rule wins).

- **Events: the event-bus render + the policy-body grant.**
  describe_event_bus renders the CreationTime/LastModifiedTime pair
  (stamped once at create / backend init), the truthy detail members
  (Description, KmsKeyIdentifier, DeadLetterConfig) and the Policy
  STRING when statements exist (responses.py:238-262; the
  python-json-dumps separators the fork renders at
  models.py:425-431); param-path statements carry the resolved bus ARN
  as Resource (models.py:1596); PutPermission's Policy body takes the
  _put_permission_from_policy fork (models.py:1612-1616) — invalid
  JSON answers "This policy contains invalid Json"
  (models.py:1539-1543) and a valid grant REPLACES the principals'
  earlier statements keyed by Sid (add_policy, models.py:516-527)
  while the parameter checks never run on that path.

- **Events: the bus-CRUD wording + gate family.** create_event_bus
  answers the duplicate (`ResourceAlreadyExistsException "Event bus
  {name} already exists."`, models.py:1663-1666) before the no-slash
  shape check (ValidationException "Event bus name must not contain
  '/'.") and returns `EventBusArn` only; DeleteEventBus rejects
  "default" with "Cannot delete event bus default." and deletes every
  other name — ghost or ARN-shaped — silently (models.py:1705-1712);
  describe_event_bus resolves the account:event-bus tail split and
  answers "Event bus {tail} does not exist." (_get_event_bus,
  models.py:1227-1237); put_events raises the WHOLE-REQUEST bus miss
  (unquoted, no per-entry failure; entries before the offender were
  already published, models.py:1498-1502); put_permission resolves
  its bus before the parameter checks (models.py:1604-1611);
  create_archive gates its source through _get_event_bus ahead of the
  duplicate check with the trailing period); list_tags_for_resource
  finds rule-tail names on any bus and bus-name tails, and misses
  answer "Rule {name} does not exist on EventBus default."
  (models.py:1714-1722). The review round added: the server-side
  >10-entries constraint arm on put_events (botocore validates only
  min, models.py:1449-1456), the registered-partner-source path in
  create_event_bus (plus the conditional slash check — a partner
  bus' name may carry the '/') and the exact-ARN tag-store prune on
  DeleteConnection; the sibling permission arms run in the fork's
  order — principal/condition/Action/StatementId shape errors
  (models.py:1564-1597), the RemoveAllPermissions arm and the
  "Statement with the provided id does not exist." miss
  (models.py:1630-1643), and a re-grant REPLACES the principal's
  earlier statements (add_permission, models.py:505-530).
- **Events: the rule `EventPattern` render keeps explicitly-empty
  values.** EventPattern="" is SDK-reachable (no min on the trait)
  and EventPattern.load stores the raw string verbatim
  (models.py:1129-1136 dump, probed 200 with a schedule) — the twin
  dropped the key.

- **Events: the ghost-bus gate + the rule render fixes.** Every
  rule-scoped op carrying a non-default EventBusName answers the
  fork's bus gate BEFORE the rule resolution — "Event bus {bus} does
  not exist." (events/models.py:1325 → _get_event_bus) — and every
  bus comparison normalizes the ARN form first
  (_normalize_event_bus_arn, models.py:1300-1303): filtering on the
  raw ARN left list_rules empty for a real bus and leaked rules
  across buses on list_rule_names_by_target. put_rule's arms run in
  the fork's order (the schedule's supported-only check precedes the
  regexes and the ghost-bus gate precedes the pattern arm,
  models.py:1265-1292) on the normalized name; EventPattern with
  ScheduleExpression together is accepted (the fork has no "both"
  rejection, probed 200); the rule render carries `CreatedBy`,
  `RoleArn` and an explicitly-empty description (models.py:359-375).

- **Events: describe_rule's miss wording + the put_targets ARN shape
  gate.** describe_rule on a missing name answers "Rule {name} does
  not exist." (events/models.py:1328) instead of the twin's "Rule not
  found: <name>"; put_targets validates every target ARN with the
  "super simple ARN check"` re.match(r"arn:[\d\w:\-/]*")` BEFORE the
  rule resolution (models.py:1399-1411) — an off-shape Arn answers
  ValidationException "Parameter {arn} is not valid. Reason: Provided
  Arn is not in correct format." ahead of the rule-miss row. The
  predicate mirrors the fork EXACTLY after the review's BLOCKER:
  `re.match` anchors the `arn:` literal at the start and the class
  NEVER needs to consume — an arbitrary tail beyond the class, unicode
  \w members, and an empty rest all match; the EMPTY Arn is a falsy
  skip out of moto's `if invalid_arn:` (the char-scan port rejected
  ARNs the fork attaches — arn:x? / arn:café-x / empty rows).
  Wire-verified: the 4-shape matrix byte-equal at both engines.

- **SSM: the error-envelope family follows the fork's message model.**
  moto's JSON error serializer splits the envelope by shape: MODELED ssm
  codes (ParameterNotFound / ParameterVersionNotFound /
  ParameterAlreadyExists / ParameterMaxVersionLimitExceeded /
  ParameterLimitExceeded / InvalidFilterOption) answer the lowercase
  `message` member AND the generic capital `Message`
  (moto/core/serialize.py:529-544), while UNMODELED auto-created shapes
  (ValidationException, InvalidFilterKey via get_error_model,
  core/errors.py:145-155) carry capital `Message` ONLY — the twin
  carried lowercase on every row (the 2026-11-11 envelope row, raw
  SigV4-replay verified 2026-11-12: ValidationError / required-type /
  ParameterNotFound / ParameterAlreadyExists all byte-equal at both
  engines). `error()` now routes by a MODELED_CODES set —
  ParameterVersionLabelLimitExceeded joined after the adversarial
  review measured its BOTH-member envelope (an 11-label
  LabelParameterVersion drive; the review added a both-members
  invariant pin for modeled rows). Two wording rows from the same
  census: an EMPTY Type rides moto's falsy
  required-miss arm — "A parameter type is required when you create a
  parameter." (models.py:2250-2256's `if not parameter_type` precedes
  the enum check) — instead of the enum error the twin emitted
  (botocore hides it; the raw-SigV4 replay exposed it).

- **SSM: the `/aws/reference/secretsmanager/` rows resolve through the
  owning Secrets Manager store.** The whole family (moto responses.py
  :171-177 + models.py:178-180, `_get_secretsmanager_parameter`):
  Without WithDecryption the gate answers ValidationException
  "WithDecryption flag must be True for retrieving a Secret Manager
  secret." ahead of any lookup (the twin answered the generic
  ParameterNotFound); WithDecryption rides the bridge
  (secretsmanager::bridge — the s3::bridge pattern, registered from
  the secretsman handler get_state) to render the secret as a
  SecureString parameter: the secret's own Name, the AWSCURRENT
  decrypted value, `Version: 0`, a SourceResult with the secret's
  describe-dict (ARN/Name/LastChangedDate/LastAccessedDate/
  NextRotationDate/DeletedDate/CreatedDate/KmsKeyId/Description/
  VersionIdsToStages/SecretVersionsToStages — measured key order), and
  the ssm ARN riding the secret's name. A missing secret answers
  "An error occurred (ParameterNotFound) when referencing Secrets
  Manager: Secret <path> not found." riding the ParameterNotFound
  both-member envelope. Live-verified 2026-11-12: gate + resolved +
  miss rows byte-equal at both engines (secret minted per engine).

- **Api Gateway v2: the identifier-miss wordings follow the fork.** The
  2026-11-11 census's apigwv2 rows land: a missing API answers
  "Invalid API identifier specified <apiId>" (the wire's Integration
  and Route questions run through the api gate first, models.py
  :1188-1191, 959-962), "Invalid Integration identifier specified
  <id>" and "Invalid Route identifier specified <id>" per-entity,
  "Invalid RouteResponse identifier specified <id>", and the
  route-response lookup resolves the ROUTE first (a missing route
  carries the Route wording even with a RouteResponseId riding along,
  models.py:1013-1020) — the twin carried "<X> <id> not found" shapes
  for all of them. Pins: apigatewayv2::identifier_wording_pins (the api
  gate + the per-kind family + the route-first row). Wire-verified
  2026-11-12: every GET-miss wording byte-equal at both engines. The
  DELETE arms after the review: delete_api / delete_route /
  delete_integration / delete_route_response on a missing id answer
  moto's silent empty 200 "{}" pops (models.py:1185-1187, 952-953,
  812-813, 497-498) instead of the twin's 404 family.

- **SQS: the redrive move preserves the receive bookkeeping and the
  receive scan keeps delivering past it.** Two measured rows from the
  2026-11-11 census: (a) moto's DLQ move passes the message object to
  the DLQ's add_message unchanged (sqs/models.py:1044-1051) —
  ApproximateReceiveCount carries across the move and the first-receive
  stamp survives, the DLQ's own receive then increments the preserved
  value (source rc 2 pre-move → "3" on the DLQ receive — the twin
  zeroed it to "1"); (b) moto's receive scan `continue`s past a
  DLQ-eligible head (models.py:1021-1034) — the fresh messages behind
  it deliver in the SAME receive up to the count, so a default (uncapped)
  receive after a redrive-threshold head neither reports empty nor
  wastes the scan. The twin re-scans within the held critical section
  until capacity is filled or the queue drains, and the moved message
  keeps its pre-scan count. Pins:
  test_redrive_move_preserves_receive_count_and_keeps_scanning
  (census: artifacts/sqs-redrive-census.py; the differential corpus
  sqs_redrive pins the rows standing). A dangling RedrivePolicy target
  keeps the recorded "Could not find DLQ for <arn>" answer (models.py
  :420-424, converged already).- **Lambda: the alias and layer miss recipes follow the fork.** The
  2026-11-12 census measured the twin's local wordings against moto's
  helpers: alias ops resolve the FUNCTION first (models.py:1554-1560 via
  _get_function_aliases → the Function-not-found arn wording, no
  version suffix); a missing alias on an EXISTING function answers
  UnknownAliasException "Cannot find alias arn: <the full alias arn>"
  (models.py:1560-1564, exceptions.py:56-60) instead of the twin's
  name-only wording; delete_alias is a SILENT no-op — moto pops with
  `pop(name, None)` (models.py:1554-1557) where the twin 404'd. The
  whole layer-miss family (a missing layer and a wrong version)
  answers moto's UnknownLayerException constant "Cannot find layer"
  (models.py:1879-1907) instead of the twin's structural messages; the
  wrong-version delete stays a silent no-op (both engines) and
  GetLayerVersionByArn stays a recorded crash-divergence — moto's
  None-return turns into an HTML 500 (models.py:1910+), the twin keeps
  its sane 404. Pins: get_alias_follows_the_function_then_moto_wording /
  delete_alias_missing_alias_is_a_silent_noop /
  update_alias_missing_fn_is_function_not_found /
  layer_misses_carry_the_unknown_layer_constant; differential corpus
  lambda_alias_layers (8 rows, 0 unexpected).


See the 2026.10.x entries below (crash-fidelity canon, CFN mirror
rollback cascade, lambda docker executor hardening, iam/kms/sfn/events
semantic fixes from the adversarial review waves).

## 2026.10.24 (shipped in 2.0.0)
- **Api Gateway v2: the identifier-miss wordings follow the fork.** The
  2026-11-11 census's apigwv2 rows land: a missing API answers
  "Invalid API identifier specified <apiId>" (the wire's Integration
  and Route questions run through the api gate first, models.py
  :1188-1191, 959-962), "Invalid Integration identifier specified
  <id>" / "Invalid Route identifier specified <id>" per-entity,
  "Invalid RouteResponse identifier specified <id>", and the
  route-response lookup resolves the ROUTE first (a missing route
  carries the Route wording even with a RouteResponseId riding along,
  models.py:1013-1020) — the twin carried "<X> <id> not found" shapes
  for all of them. Pins: apigatewayv2::identifier_wording_pins (the api
  gate + the per-kind family + the route-first row). Wire-verified
  2026-11-12: every GET-miss wording byte-equal at both engines; the
  DELETE rows stay the twin's own 404 family after this slice — moto's
  deletes are silent pops (models.py:952-953, 812-813, 497-498,
  ~1186-1187) and land in the next tranche. The dead
  "RouteResponse identifier" arm without the id interpolation was
  dropped for the id-bearing wording.
- **Lambda follow-up on the SAME tranche (the adversarial review rows):**
  create_alias resolves name+qualifier in ONE split call
  (models.py:1574 → 1724-1738) so the unknown-function arn carries the
  ":<version>" suffix ("…:function:<fn>:1" / "…:<fn>:$LATEST" — the
  review's BLOCKER row: previously the bare-name arn); the
  duplicate-alias answer is ConflictException "Alias already exists:
  arn:…:function:<fn>:<alias>" (models.py:1578-1580, exceptions.py
  :46-50) instead of the twin's ResourceConflictException. Recorded
  (NOT ported — the review's rows, for their own tranches): the alias/
  layer SUCCESS statuses (moto 201s at responses.py:399,405,421,351-355
  vs the twin's 200/204 family); list_layer_versions newest-first order
  (responses.py:365-366); GetLayerVersionByArn: moto 5.2.5 never
  registers the action and 500-crashes EVERY call
  (moto/core/responses.py:483) — the earlier CHANGELOG cited the
  models.py:1910+ helper; that is unreachable from moto_server. Corpus
  lambda_alias_layers now carries create_alias v1/$LATEST rows (10
  rows, 0 unexpected). The adversarial review's re-scan row
  was fixed by receipt-handle exclusion passes
  (receive_messages_excluding) — moto's scan visits each queued
  message once per call, so a VisibilityTimeout=0 delivery must not
  re-receive in a later pass of the same call and inflate
  ApproximateReceiveCount into a spurious DLQ move; the flaky in-process
  pin came out in favor of the standing corpus step.

- **SNS: the validation table.** The 2026-11-11 census gaps all follow
  moto's wire now (lines pinned in the crate pins): Publish
  MessageAttributes validate at entry — a DataType off the
  String/Binary/Number prefix set answers the supported-set sentence and
  a non-castable Number answers the nested ParameterValueInvalid text
  (sns/responses.py:84-110); MessageStructure=json parses per
  SUBSCRIPTION (models.py:259-260, :419-434) so a zero-subscription
  topic accepts any body and subscribed misses answer "Message is not
  valid JSON." / "Message does not contain {protocol} or default
  keys." (the twin previously rejected at publish entry and fell back
  to the raw body on missing keys); Subscribe rejects ghost application
  endpoints with the arn{endpoint}-spaced wording (models.py:672-677);
  SetSubscriptionAttributes runs the six-name whitelist before the
  subscription lookup (models.py:900-906 — the single-word
  "AttributeName" row) and missing subs answer "Subscription with arn …
  not found"; CreatePlatformEndpoint's token dedupe spans the account
  store — a carried token answers the EXISTING arn even under another
  application, different CustomUserData answers the already-exists
  InvalidParameter (models.py:829-846, cross-app row measured).
  Deliberate divergences recorded: SetSubscriptionAttributes with a
  non-JSON FilterPolicy — the fork 500s on the unguarded json.loads
  (models.py:918), the twin answers a sane 400 "Filter policy is not
  valid JSON" (and an EMPTY value clears as a no-op per the fork's `if
  value:` arm, models.py:916-918); the PublishBatch lane carries no
  per-entry attribute validation (the twin never parsed batch
  attributes — an arm of its own); a publish with a missing
  MessageAttributes DataType key crashes the fork (KeyError at
  responses.py:80, an HTML 500) while the twin answers sanely;
  FilterPolicy operator validation (unknown match types → fork 400)
  stays deferred; publish-time SQS bridge failures stay swallowed by
  the twin where the fork raises them through (pre-existing; a
  plumbing tranche).
  Pin additions from the SNS adversarial review: MessageStructure
  non-json rejects at ENTRY ("MessageStructure must be 'json' if
  provided", models.py:758-760 — previously accepted); an EXPLICIT
  StringValue:"" answers the type-first-CHARACTER wording
  (responses.py:107-113 — `data_type[0]` renders 'S') while a MISSING
  StringValue key rides transform None past the empty check and an
  empty DataType carries its own arm (responses.py:79-82); the
  structured selector uses python truthiness (models.py:422-424 — an
  empty "" falls through to default and a JSON number rides the SQS
  body as its literal, driven through a real queue); Subscribe dedupes
  an identical (topic, endpoint, protocol) call to the EXISTING arn
  (models.py:662-665). Pins: publish_rejects_bad_attribute_type_prefix /
  publish_rejects_non_castable_number_attribute /
  publish_structure_parses_per_subscription /
  subscribe_rejects_ghost_application_endpoint /
  set_subscription_attributes_gates / platform_endpoint_token_dedupe /
  set_subscription_attributes_empty_filter_policy_is_a_noop /
  publish_rejects_non_json_message_structure / publish_attribute_empty_arms /
  publish_structure_falsy_keys_fall_through / subscribe_dedupes_identical_
  subscription; census artifacts/sns-tranche-census.py converged per row.

- **Step Functions: the machine-name gate, missing-entity wordings, the
  execution-ARN shape, and pagination tokens all mirror the fork.**
  The 2026-11-11 census found the twin accepting anything on
  create_state_machine; moto enforces `_validate_name`
  (stepfunctions/models.py:905-914 — the real-AWS charset at :505-541
  plus control characters, then the >80-member rule through
  NameTooLongException, exceptions.py:66-73 rendering the modeled
  "1 validation error … Member must have length less than or equal to
  80"). Misses now carry the fork's wordings: "State Machine Does Not
  Exist: '<arn>'" (models.py:724 — DescribeStateMachine/StartExecution/
  ListExecutions/ListStateMachineAliases answer the same shape; a
  missing machine on the fan ops is a 400, not a silent 200-empty page,
  models.py:819-836) and "Execution Does Not Exist: '<arn>'"
  (models.py:852, 969-976). `nextToken` on healthy lists OMITS the
  member (moto's serializer drops None members, core/
  serialize.py:407-411 — the measured {"executions":[]} shape), and a
  non-decodable `nextToken` on the four PAGINATION_MODEL ops answers 400
  InvalidToken "Invalid Token: Invalid token" (utilities/paginator.py
  :110-131). An execution ARN whose shape fails the fork's
  `accepted_exec_arn_format` (models.py:608-612) answers 400 InvalidArn
  with the Execution-Does-Not-Exist text (:930-935 — the machine-shaped
  execution ARN measured live). Execution ARNs mint with the fork's
  `arn:<part>:states:<region>:<acct>:execution:<machine-name>:<run>`
  template (models.py:352-360) instead of riding the machine ARN
  prefix; the express variant keeps that shape on `:express:`
  (the fork has no express template — unmeasured, era behavior).
  Deliberate divergences (not ported): moto's
  `list_state_machine_versions` on a missing machine 500s unguarded
  (the twin answers a sane 200-empty) and moto's default no-execute
  execution engine leaves `RUNNING` (the twin executes the ASL like
  real AWS — the pre-existing design rationale).
  Pins: in-crate create_rejects_name_with_space / create_rejects_long_
  name / start_execution_rejects_bad_name / list_executions_missing_
  sm_400 / list_aliases_missing_sm_400 / missing_machine_wording_
  matches_moto / missing_execution_wording_matches_moto / describe_
  execution_bad_arn_shape_is_invalid_arn / list_ops_gate_tokens_and_
  omit_null_next_token / token_gate_inconsistent_checksum_message.
  The adversarial review's live rows added the rest of the ladder
  (all measured): decoded pagination tokens run moto's checksum arm — a
  token the twin never mints carries no `parameterChecksum`, so it
  answers InvalidToken "Invalid Token: Input inconsistent with page
  token: {'limit': 1}" with the python repr (utilities/paginator.py
  :118-125, :135-143); stop_execution and get_execution_history run the
  execution-ARN shape gate first (models.py:826, 861 — the review's
  machine-shaped rows measured InvalidArn); DescribeStateMachineFor
  Execution answers ResourceNotFound "Resource not found: '<arn>'" for a
  missing execution with no shape gate (models.py:869-874); the alias
  family (describe/update/delete) runs moto's ladder (models.py:
  727-762) — the owner-miss wording carries the truncated owner ("…
  :stateMachine:<n>:alias'"), the alias-row miss is wrapped once more
  ("Resource not found: 'State Machine Alias Does Not Exist: '<arn>''",
  exceptions.py:74-76), update refuses both-absent fields first
  (responses.py:204-210), and delete is no longer a silent 200.

- **Lambda: the create path resolves the Role against the IAM registry.**
  moto's `LambdaBackend.put_function` gates the role three ways, in
  order (awslambda/models.py:1753-1772): the `InvalidRoleFormat` regex
  (`arn:(aws[a-zA-Z-]*)?:iam::(\d{12}):role/?[a-zA-Z_0-9+=,.@\-_/]+`,
  awslambda/exceptions.py:32, matched like `re.match` — start-anchored,
  no end anchor, so trailing junk still passes the shape and lands on
  the next gate), then the ARN's account slot vs the function's account
  (`AccessDeniedException`, "Cross-account pass role is not allowed."),
  then `iam get_role_by_arn` (an exact full-ARN compare;
  iam/models.py:2193-2197; a miss answers 400
  `InvalidParameterValueException` "The role defined for the function
  cannot be assumed by Lambda."). The twin stored `Role` verbatim and
  never looked it up, so every static-Role create succeeded where the
  oracle 400s (2026-11-10 rows: unknown-role, bare-role,
  cross-account-missing). The gate reads IAM through a new
  regionless-state bridge (`iam::bridge`, registered from
  `IamHandler::get_state`, mirroring `s3::bridge`/`lambda::bridge`) — an
  IAM-untouched account answers the missing-role error like moto's
  auto-vivified empty IAM backend. An existing function + unknown role
  still reports 409: moto resolves the function before put_function
  (responses.py:137-145), and the twin keeps the conflict check first.
  The whole create-shape render now splits on_create (moto
  models.py:815-816 renders LastUpdateStatus only "after the first
  creation"; the created Configuration carried the extra field,
  publish_version keeps it, responses.py:210-216).
  Pins: in-crate create_function_rejects_unknown_role_arn /
  create_function_accepts_role_in_the_iam_bridge /
  create_function_rejects_role_off_the_arn_pattern /
  create_function_rejects_cross_account_role /
  create_function_dup_conflict_precedes_the_role_gate; differential
  corpus lambda_roles (9 rows, 0 unexpected, incl. the policy family
  which already matched moto's "Function not found: <arn>" 404s). One
  census row stays deliberately divergent: a CreateRole minted with the
  raw 12-digit key `999999999999` lands in moto's default account (its
  raw-key model has no foreign accounts), so moto's cross-account gate
  never fires for that row, while the twin's documented
  12-digit-key=account convention records a real cross-account ARN and
  answers AccessDeniedException — both engines converge once accounts
  are pinned via their headers (x-moto-account-id / X-Robotocore-Account).

- **STS: cross-account AssumeRole acts in the account the RoleArn
  names.** moto derives the assumed session's account from an anchored
  iam search over the RoleArn (`^arn:<partition>:iam::<digits>.+`,
  sts/models.py — leading zeros preserved, any other ARN falls back to
  the caller's account); the twin minted the caller's account, so its
  printed `AssumedRoleUser.Arn` and the token-caller `GetCallerIdentity`
  both published the wrong account on every cross-account assume
  (the legacy-issued-keys pin asserted moto's answer and failed). The
  mint handler now mirrors the anchored search verbatim. A 14+-digit
  run stays intentionally divergent: moto's own XML writer
  garbage-crashes there (non-XML `ResponseParserError`) while the twin
  answers 200 with the verbatim run — matching a crash is off the bar.
  Pins:
  tests/compatibility/legacy-py-provider/test_sts_issued_keys_compat.py,
  cross_account_assume_acts_in_the_rolearn_account,
  rolearn_account_edges_match_moto.
- **S3: replication rides the MPU-complete path.** The twin's
  replication engine mirrored store semantics on the direct put paths
  but the multipart-completed object missed it (#475-review lead).
  CompleteMultipartUpload now calls maybe_replicate like the put
  paths — the completed object lands in the destination bucket per
  the source bucket's enabled replication rule (verified live:
  versioned source, enabled rule, MPU complete → dst copy). Pin:
  TestS3TaggingVersioning.test_mpu_complete_replicates.
- **S3: the multipart tag lane.** moto parses x-amz-tagging at
  CreateMultipartUpload (responses.py:3137 — NOT validated at create)
  and routes the stored pending tags through put_object_tagging at
  CompleteMultipartUpload (models.py:2744): a bad set fails the
  complete AFTER the object stores (present, untagged) while the
  ObjectCreated:Put event — moto's put_object fires it before the
  tagging raise (review-probed live) — is already out; the success
  path fires BOTH Put and CompleteMultipartUpload. The twin ignored
  the header on both MP surfaces. The #474 OPEN tape's MPU
  lane is closed with this (the '+'-decoding and decode-before-split
  raw edges stay parked).
- **S3: bucket replication mirrors moto's PUT/GET contract.** PUT now
  normalizes each rule at store time (moto models.py:2233-2247): a
  missing Priority defaults to 1 and a missing ID becomes a random
  30-char alnum; the versioning gate's message now matches moto's
  verbatim ("...to apply a replication configuration"). GET REBUILDS
  the rules (moto responses.py:1419-1437): it renders
  ID/Priority/Status/Destination, forces
  DeleteMarkerReplication:{"Status":"Disabled"} and an empty
  Filter:{"Prefix":""} — dropping the user's stored prefix and
  delete-marker setting (live-probed on moto; the STORED copy keeps
  them so the replication engine's prefix filtering still works).
  Committed pins: an exact GET-rebuild shape battery (filtered + no-filter PUTs + explicit ID round trip) and the verbatim versioning gate message. Prior behavior echoed the stored XML verbatim (Rules wrapped in a
  plural <Rules> element that botocore's flattened
  ReplicationConfiguration.Rules parse DROPS — moto's wire carries
  bare <Rule> elements). MP-complete replication rides the #477
  wiring. Pins: live GET rebuild (filtered + no-filter PUTs) + the
  full compat suite.
- **S3: duplicate tag keys collapse per path — header FIRST value,
  XML LAST value.** moto's two wire arrivals collapse differently
  (live-probed both): the header path's `parse_qs → values[0]`
  keeps the FIRST duplicate value ("k=1&k=2" stores 1) while the XML
  path's dict re-assignment keeps the LAST ("a/v1 + a/v2" stores v2).
  The twin ran last-value on both paths. collapse_tags now takes the
  per-path policy (moto responses.py:2852-2867, #472 ledger edge closed).
  Pin: TestS3TaggingVersioning.test_header_duplicate_key_keeps_first
  _value.
- **S3: GET TagSet renders storage (insertion) order.** moto's tagger
  iterates its dict in insertion order; the twin's GET TagSet rendered a
  HashMap iteration after the #472 ledger edge flagged it as
  nondeterministic. The stored tag set became an ordered pairs vec
  (duplicates already collapse first-position/last-value at the
  wire-parse layer); snapshots restore BOTH shapes (map or pairs) via
  the tagged helper. Pin:
  TestS3TaggingVersioning.test_get_tagging_preserves_insertion_order
  (live cross-checked against moto's member-for-member order).
- **S3: object-tag deep validation (the shared tagger mirror).** moto's
  PutObjectTagging runs the s3-custom checks (>10 tags → BadRequest;
  aws:-prefixed keys → InvalidTag) and then the SHARED validator
  (utilities/tagging_service.py:109-169, live-probed): per-member
  key/value length caps (128/256), the `^(?!aws:)[{a-zA-Z0-9
  }_.://=+-@%]*$` key class and the value class — all collected into
  ONE compound InvalidTag ("N validation errors detected: ...",
  indexed by TagSet position). The twin stopped at >10 + the prefix;
  129-char keys, `k(x)`-shaped keys, 257-char values and `v(x)` values
  were accepted. The x-amz-tagging HEADER path validates on PutObject
  too (live-probed on moto). The Rust regex crate has no lookahead —
  the aws:-prefix + character-class check is by hand with moto's
  message text preserved verbatim. moto's wire arrival is a DICT —
  duplicates collapse first-position/last-value BEFORE the count and
  compound validators (11 members / 10 unique keys with one dup is
  accepted; the compound indexes the collapsed position) — the twin
  collapses the same way. The member validations are INDEPENDENT ifs
  (one member can answer length + regex errors at once). Order-of-
  operations mirrors moto: PutObject stores the object first, then the
  tag header validates — a failed header leaves the object present and
  UNTAGGED (review-probed live); CopyObject's x-amz-tagging-directive =
  REPLACE runs the header's collapsed list through the same validator
  after the copy stores — the failed copy keeps the COPIED (source)
  tags, and a tag-only self-copy still answers InvalidRequest (moto's
  must-change condition does not count the tagging directive;
  live-probed).
- **Kinesis: PutRecord/PutRecords carry the stream's live
  EncryptionType.** AWS's own put captures (CLI reference put-record /
  put-records outputs on KMS streams) carry
  `"EncryptionType": "KMS"`; the botocore model lists the member only
  as OPTIONAL, and whether real AWS renders it on a PLAIN stream is an
  open real-AWS observation — the twin echoed the constant
  `"EncryptionType": "NONE"` unconditionally, which was already stale
  on KMS streams once StartStreamEncryption ran (review lead O2 from
  the #460-era kinesis pass). Both put responses now render the
  stream's stored value (NONE after Stop) — moto's put responses omit
  the member entirely (kinesis/responses.py:108-123, KMS streams
  included while moto's describe renders KMS — recorded known diff;
  the member follows the describe shapes' real-AWS preference and the
  standing presence pins). 2 pins tightened from presence-only to the
  live round trip — NONE → KMS → NONE on BOTH surfaces (put_record and
  put_records, stop leg included).
- **Lambda: ESM bodies carry the wave-2 `spec.get` members.** moto
  stores `KMSKeyArn`, `MetricsConfig`, `ProvisionedPollerConfig`,
  `Queues`, `SourceAccessConfigurations` and
  `DocumentDBEventSourceConfig` (awslambda/models.py:1331-1347) and
  renders them through the configuration dict (1414-1428); the twin
  dropped them on the floor (the #463 review's shape-gap list,
  wave 2). Create stores; moto's elif loop (models.py:2238-2264)
  mutates the five updateable ones — provided mutates, omitted
  preserves; `Queues` has no update handler (botocore itself rejects
  Queues on UpdateEventSourceMapping) and is create-immutable. Raw
  null/wrong-type caveat inherited from #467 (recorded, SDK-invisible).
  Pins: TestEventSourceMappingOptionalConfig.test_wave2_members_render
  (boto3) plus the crate's extended
  esm_optional_config_members_store_render_and_update (KMSKeyArn/
  MetricsConfig mutation + Queues immutability).
- **Cognito: DeleteUserPool refuses a DeletionProtection=ACTIVE pool.**
  real AWS: "When you try to delete a protected user pool in a
  DeleteUserPool API request, Amazon Cognito returns an
  InvalidParameterException error" (botocore UserPoolType.
  DeletionProtection doc); deactivation is the UpdateUserPool INACTIVE
  write. moto deletes unconditionally (recorded known diff — the twin
  is real-AWS-preferred on this surface since #456). The guard claims
  only an EXPLICIT stored ACTIVE member (absent = the INACTIVE
  default, still deletable); the error MESSAGE text is twin-authored —
  the recorded oracle pins the code, not the string. 2 new pins in
  TestDeletionProtectionRender (DeleteGuardBlocksActivePool:
  refuse → pool survives → deactivate → delete → 404;
  DeleteWithoutMemberStillWorks anchor).
- **Lambda: ESM bodies carry the five optional configuration members.**
  moto stores `StartingPositionTimestamp`, `ParallelizationFactor`,
  `DestinationConfig`, `ScalingConfig` and `TumblingWindowInSeconds` via
  `spec.get` (awslambda/models.py:1327-1350) and renders FOUR of them
  through its None-filtered configuration dict (1413-1431 — the dict has
  no `StartingPositionTimestamp` key at all; raw-HTTP-verified by the
  #467 review); the twin dropped them on the floor — a terraform-managed
  mapping carrying any of them (parallelization_factor and scaling
  _config are provider schema attributes for
  aws_lambda_event_source_mapping) phantom-re-planned those attributes
  forever. Create stores the wire values; moto's elif-loop update
  semantics (models.py:2238-2260): provided members mutate, omitted
  members are preserved; StartingPositionTimestamp is create-immutable
  (botocore omits it from the update input; moto has no update handler)
  and stored-but-never-rendered in the twin (moto-mirror; the real-AWS
  render is a recorded model-derived divergence under the moto-is
  -oracle policy — no drift stack sets it). botocore MODELS all five on
  the output shape, so the pins are boto3-level:
  TestEventSourceMappingOptionalConfig (render + absent-when-unset;
  update-overrides-provided) plus the crate's
  esm_optional_config_members_store_render_and_update (the
  AT_TIMESTAMP store-without-render + immutability case). Raw-only
  caveat (recorded, unreachable via boto3): moto's update assigns the
  raw spec value on an explicit null or a wrong type (floatfactor,
  string scaling config) — the twin preserves the old value for those
  instead of mutating to moto's drop-the-member state; the pre-existing
  FilterCriteria slot stores explicit nulls verbatim (neither matches
  moto's third behavior); all three are invisible to SDK clients.
  MetricsConfig/Queues/others stay parked.
- **Lambda: ESM bodies drop the phantom `LastProcessingResult`
  member.** moto stores the member as `None` (awslambda/models.py:1407)
  and its None-filter (1433-1434) drops it outright — moto bodies never
  render it; the twin inserted `"LastProcessingResult": null` on every
  ESM body. Invisible through boto3 (parsers.py:705 drops null
  members) but raw-wire-visible to non-botocore clients (no SDK
  observes a decoded difference — null/absent parse identically), and
  a misattributed
  comment claimed moto-mirroring (#463 review lead). Pinned by the
  dict-contract test's absence assert (red pre-fix — the member rode
  the body).
- **Cognito: user-pool DeletionProtection stores on create/update.**
  botocore models the member on CreateUserPool/UpdateUserPool (enum
  ACTIVE|INACTIVE) and on the UserPoolType output. moto has no literal
  handling: the whole body passes into `extended_config`
  (cognitoidp/models.py:470-472 — DEFAULT_USER_POOL_CONFIG plus provided
  keys), so moto stores the passed value and renders it, while its
  describe omits the member for pools CREATED without one (no default
  — the #456-recorded diff) and an update that OMITS the member resets
  it (botocore's UpdateUserPool doc: "if you don't provide a value for
  an attribute, Amazon Cognito sets it to its default value"). #456
  fixed the describe render; the storage half still dropped the wire
  value, so a terraform pool with `deletion_protection = ACTIVE`
  flipped back on the next refresh. Create stores the wire value;
  UpdateUserPool mutates it and RESETS to the INACTIVE default when the
  caller omits the member (matching both oracles — an earlier draft of
  this fix preserved on omit, falsified by the adversarial reviewer's
  live moto probe and botocore prose). describe renders stored-or-
  INACTIVE. TestDeletionProtectionRender gains 3 pins:
  CreateStoresDeletionProtection;
  UpdateFlipsAndResetsDeletionProtection (flip → unrelated update →
  reset to INACTIVE → INACTIVE write-back; the first two legs are red
  pre-fix). A terraform modify path must therefore always re-send
  deletion_protection — as the provider does.
- **Lambda: ESM bodies carry the per-mapping `Tags` member.** moto's
  get_configuration renders `Tags` UNFILTERED (awslambda/models.py:1429
  — `{}` survives its None-filter), so all five ESM bodies (create/
  update/delete/get/list) describe the mapping's tags, empty or not;
  the twin's esm_dict omitted the member outright. (Real AWS's
  documented EventSourceMappingConfiguration response does NOT — the
  member rides only the request — and botocore's model mirrors that.)
  The terraform provider reads mapping tags via
  ListTags, so the drift oracle never caught the omission (#461
  review-lane lead). Pinned IN-PROCESS ON PURPOSE:
  lambda::handler::tests::esm_wire_dict_carries_tags_member — botocore's
  EventSourceMappingConfiguration model has no `Tags` member, so its
  response parser silently drops the member and no boto3-level test can
  observe it on either side.
- **Kinesis KeyId renders in both describe shapes.** moto renders the
  stored KeyId unconditionally (kinesis/models.py:449, 466 — null for a
  NONE stream, the configured ARN once StartStreamEncryption ran, null
  again after Stop); the twin hardcoded null in the raw describe and
  omitted the member from the summary, so a KMS-encrypted stream made
  the terraform kms_key_id refresh (which sets kms_key_id from the
  summary) run the same phantom-drift loop the EncryptionType fix
  closed. Pinned
  TestDescribeStreamSummaryShape.test_key_id_renders_in_both_describe
  _shapes (absence-pins for the null case — botocore drops null
  members at parse time, so the null-on-wire claim rests on the
  json! source, not the pin — plus the KMS round trip).
- **Lambda: tag calls on an event-source-mapping ARN resolve the
  mapping, not a function.** moto's `_get_resource_by_arn`
  (awslambda/models.py:2447-2462) routes the `event-source-mapping`
  ARN family to the ESM store by uuid; the twin fed the whole ARN
  through the function resolver and 404'd "Function not found", which
  aborted the terraform provider's event_pipeline drift refresh (its
  apply grafts tags via TagResource/ListTags on the mapping). Mappings
  now carry per-mapping tags (create stores the wire `Tags` per moto
  models.py:1348; update carries the map through), and
  ListTags/TagResource/UntagResource dispatch on the ARN member;
  unknown uuid = moto's RESTError 404. Pins:
  TestEventSourceMappingTags (Routing, Unknown404, TagUntagRoundTrip,
  UpdatePreservesTags, FunctionPathRegression).
- **Kinesis DescribeStreamSummary renders EncryptionType.** The
  terraform kinesis refresh reads DescribeStreamSummary and the twin's
  summary omitted the member entirely; moto and real AWS always carry
  it (default NONE). Both describe shapes now share the stream's
  stored encryption value; pinned
  TestDescribeStreamSummaryShape.SummaryAndDescribeShareEncryptionType.
- **SNS DisplayName echo.** GetTopicAttributes echoes DisplayName EMPTY
  when the topic has no display name (moto/real-AWS parity; live-probed)
  — the twin's fallback to the topic NAME made the terraform refresh
  flag a perpetual `-display_name -> null` plan on the monitoring drift
  stack (now PASSES end-to-end).
- **Lambda runner discovers the repo venv python + honest import
  errors.** 28 cross-service lambda-invocation tests failed with
  Runtime.ImportModuleError naming the HANDLER module: the runner's
  python3 was the daemon's PATH python (no boto3) while every
  cross-service handler imports boto3. The runner now discovers the
  repo `.venv/bin/python3` (current_exe walk-up; moto-parity: the
  runner environment owns its deps, ROBOTOCORE_PY still wins), and
  import errors name the REAL missing module
  ("Cannot find module: boto3 (imported by lambda_function)") like
  real AWS's ImportModuleError.
- **Drift harness: missing Cognito/Kinesis provider endpoints.** The
  2026-11-06 "twin rejects cognito/kinesis" drift row (both answering
  real-AWS's UnrecognizedClientException) was a harness gap, not a twin
  bug — the provider override lacked `cognitoidp` and `kinesis`
  endpoints so those requests reached the REAL global endpoints. With
  the endpoints added, auth_stack applies and plans clean end-to-end.
- **Cognito user-pool describe renders DeletionProtection** (default
  INACTIVE like real AWS; moto omits it — the TF oracle flagged its
  absence as a permanent plan). Pin added. Also in the
  cognito-refresh family: the pool schema drift remains open.
- **EC2 security-group row grouping + SecurityGroupRules view.** Two
  wire divergences from the wave-2 pinning pass (both live-probed):
  the SG describe folds same-(protocol, ports) permissions into one row
  with concatenated ranges like moto, and DescribeSecurityGroupRules
  canonicalizes the all protocol to FromPort/ToPort -1 (the port-less
  seeded default row rendered the keys absent).
- **EC2 terraform-provider wire chain (drift wave 2).** Four root causes
  from the TF_LOG wire session
  (`docs/semantic-audit-2026-11-06/terraform-drift.md`), each
  live-verified: route-table association rows carry RouteTableId +
  AssociationState (the association waiter's schema); protocol -1
  SecurityGroup parses drop FromPort/ToPort like moto's
  SecurityGroupRule so the provider's default-revoke shape key-matches
  the seeded rule; the VPC's main route table seeds a main association
  and DescribeRouteTables answers the association.* filters; and
  IGW/route-table/security-group creates consume TagSpecifications
  (previously dropped), with new-VPC enableDnsSupport defaulting true
  — the vpc_network and static_website stacks now pass the drift
  oracle end-to-end.
- **EC2 new-security-group default egress shape.** The terraform drift
  rerun's vpc root cause (`docs/semantic-audit-2026-11-06/terraform-drift.md`):
  create_security_group seeds the default all-egress rule with real
  AWS's full shape (`IpProtocol: -1` + `IpRanges: [{CidrIp: 0.0.0.0/0}]`)
  instead of a bare protocol — the provider-style revoke now matches
  and a second revoke answers InvalidPermission.NotFound like moto.
- **IAM instance-profile / certificate / login-profile wording.** The
  remainder of finding 23 (`docs/semantic-audit-2026-11-06/dynamodb-iam.md`,
  live-probed): instance-profile ghosts carry moto's "Instance profile
  {n} not found"; server-certificate raises append the trailing period
  ("The Server Certificate with name {n} cannot be found."); login
  profiles resolve the user FIRST on get/delete (create and update
  already did) so a ghost user surfaces "The user with name {n} cannot
  be found." and the "Login profile for {n} not found" arm only answers
  an existing user; and the duplicate create_login_profile now answers
  moto's EntityAlreadyExists "User {n} already has password".
- **IAM policy-arn wording + DeletePolicyVersion contract.** Finding 23's
  policy row of the moto audit and finding 22's close-out
  (`docs/semantic-audit-2026-11-06/dynamodb-iam.md`): all eight
  policy-arn ghost raises carry moto's "Policy {arn} not found";
  DeletePolicyVersion stays regex-gate-free exactly like moto (a ghost
  version answers the generic "Policy not found", junk ids included)
  with the DeleteConflict 409 for the default version — every row
  live-probed.
- **Terraform drift rerun.** Tranche 16
  (`docs/semantic-audit-2026-11-06/terraform-drift.md`): 7 of 8 stacks
  still fail; the vpc failure traced to rule-SHAPE drift — the twin's
  default all-egress rule carries an empty IpRanges where real AWS
  records `[{CidrIp: 0.0.0.0/0}]`, so the provider-style revoke answers
  InvalidPermission.NotFound; the Go-SDK-side TF_LOG wire session
  remains the confirmation oracle for it and the
  Kinesis/Cognito UnrecognizedClientException row.
- **S3 bucket-level PUT validation.** Finding 15 of the moto audit
  (`docs/semantic-audit-2026-11-06/sqs-s3.md`): CreateBucket runs moto's
  region gate before any bucket resolution — us-east-1 rejects its own
  explicit LocationConstraint (InvalidLocationConstraint) and permits
  creating other regions' buckets (bucket_region stamped from the
  constraint); every other region requires a present-and-matching
  constraint (IllegalLocationConstraintException, moto's two sentences);
  owned recreation is idempotent only for the us-east-1 pair and
  otherwise answers BucketAlreadyOwnedByYou 409 (the twin's per-region
  state cannot see moto's global cross-region collision rows — recorded
  twin-preferred architecture gap). PutBucketVersioning mirrors the
  `<Status>[A-Za-z]+</Status>` regex: no match → moto's bare 404; any
  matched charset (junk casing included) stores verbatim and
  GetBucketVersioning echoes it exactly, with the derived unversioned
  feature flag for non-Enabled/Suspended strings.
- **IAM policy-document validation.** Finding 16 of the moto audit
  (`docs/semantic-audit-2026-11-06/dynamodb-iam.md`): a port of moto's
  IAMPolicyDocumentValidator (crates/iam/src/policy_validation.rs) runs on
  CreatePolicy/CreatePolicyVersion (before the name/arn lookups, per
  moto's order), PutUserPolicy/PutRolePolicy/PutGroupPolicy (after the
  entity resolution) and UpdateAssumeRolePolicy's trust flavor — moto's
  layer order with verbatim messages, verified over a 28-shape live
  matrix. moto quirks kept: empty-value unknown Condition operators,
  reverse-sorted resource lists, the legacy `resource[2]` check.
- **SetDefaultPolicyVersion shape gate.** Finding 22: the start-anchored
  `v[1-9][0-9]*(\.[A-Za-z0-9-]*)?` version-id regex runs before the
  policy lookup with moto's ValidationError sentence (re.match is not
  fullmatch, so trailing junk like "v1junk" still passes through to
  NoSuchEntity), and the not-found arm now carries moto's "Policy {arn}
  version {v} does not exist or is not attachable."
- **DynamoDB 1 MB result-size pagination.** Finding 3 of the moto audit
  (`docs/semantic-audit-2026-11-06/dynamodb-iam.md`): Query and Scan
  pages now break when the next raw item would pass moto's
  RESULT_SIZE_LIMIT of 1,000,000 bytes — the oversize candidate is
  neither counted nor appended and LastEvaluatedKey stays on the last
  included result, with pre-filter accrual (filtered-out items consume
  size) and COUNT scans paginating like moto's. Number values keep the
  AWS sizing formula (moto #10176), recorded twin-preferred.
- **DynamoDB ConsumedCapacity rendering.** Finding 9: the single-item and
  read legs of the include_consumed_capacity family now render —
  PutItem/DeleteItem at 1.0, GetItem at 0.5 (misses included),
  Query/Scan at 1.0 — gated on ReturnConsumedCapacity TOTAL/INDEXES,
  with moto's INDEXES layouts (Table member; any IndexName parked under
  LocalSecondaryIndexes, GSI or LSI alike), moto's UpdateItem always-0.5
  quirk kept verbatim, and the decorator's enum validation on the raw
  wire.
- **IAM List\* operations resolve the entity.** Finding 21 of the moto
  audit (`docs/semantic-audit-2026-11-06/dynamodb-iam.md`): ListUserTags,
  ListUserPolicies, ListAttachedUserPolicies, ListRoleTags,
  ListRolePolicies, ListAttachedRolePolicies, ListGroupPolicies,
  ListAttachedGroupPolicies and ListPolicyTags answer `NoSuchEntity` 404
  with moto's exact sentences — get_group's "Group {n} not found" for the
  group arms — instead of an empty 200 (ListGroupTags is botocore-absent;
  ListAccessKeys already raised). The review pass also closed the
  family's remaining silent-200 rows: ListSSHPublicKeys and
  ListSigningCertificates resolve the user; bogus ssh/certificate ids
  raise moto's "The {SSH Public Key|Certificate} with id {id} cannot be
  found"; AddUserToGroup resolves the user before the group and
  RemoveUserFromGroup raises "User {n} not in group {n}"; DeleteGroupPolicy
  resolves the group then the policy; GetGroup's raise arm carries
  get_group's short sentence.

- **IAM delete-semantics and boundary contracts.** The moto audit's
  eleventh tranche (`docs/semantic-audit-2026-11-06/dynamodb-iam.md`,
  findings 17–20): `DeleteRolePolicy` resolves the role and the policy
  (`NoSuchEntity` on both absences — the blind arm of the otherwise
  checked user/group siblings); `DeleteRole` with the role still in any
  instance profile raises moto's `DeleteConflict` conflict before the
  policy checks and no longer strips the role from profiles the caller
  never touched; `DeleteInstanceProfile` with attached roles raises
  `DeleteConflict` instead of orphaning them; permissions-boundary
  operations (`Put`/`DeleteUser`/`RolePermissionsBoundary`) resolve the
  entity (`NoSuchEntity`) and validate the boundary arn shape (moto's
  "Value (...) ... is invalid"), and `CreateRole` now validates and
  stores the `PermissionsBoundary` parameter it used to drop. 5 new
  compat tests.

- **SQS validation family: CreateQueue attribute contracts, redrive-policy
  validation, delete-message grace.** The moto audit's tenth tranche
  (`docs/semantic-audit-2026-11-06/sqs-s3.md`, findings 2, 3 and 6):
  `CreateQueue` enforces the FIFO name rule (`InvalidParameterValue`),
  the MaximumMessageSize bounds (`InvalidAttributeValue` — moto's exact
  sentence), and moto's sent-keys-only re-create comparison
  (`QueueAlreadyExists` on any differing sent attribute, identical
  re-create still idempotent). The `RedrivePolicy` is validated on
  create and on `SetQueueAttributes` like moto's `_setup_dlq` — JSON or
  dict shape, `deadLetterTargetArn` and `maxReceiveCount` presence, the
  DLQ arn resolved against the account's own queues
  (`AWS.SimpleQueueService.NonExistentQueue`), and the FIFO mismatch
  (`InvalidParameterCombination`). `DeleteMessage` accepts repeat
  deletes of an already-deleted handle as moto's graceful no-op (a
  FIFO-evicted deleted-handles set per queue), and
  `DeleteMessageBatch` failure rows carry `SenderFault: true` and
  moto's per-handle wording.

- **DynamoDB Query: the KeyConditionExpression is schema-validated.** The
  moto audit's ninth tranche (`docs/semantic-audit-2026-11-06/
  dynamodb-iam.md`, finding 2's open half): a Query now validates its KCE
  against the queried index's schema exactly like moto's validate_schema —
  a missing hash key answers `Query condition missed key schema element:
  {pk}`, a hash key under a non-equality operator answers `Query key
  condition not supported`, an unknown KCE attribute answers missed-element
  when a schema range key is missing (moto reports the first missing range
  key) and the generic shape otherwise, an empty-string hash key carries
  moto's KeyIsEmptyStringException contract, and a Query with no
  KeyConditionExpression answers `Either KeyConditions or QueryFilter
  should be present` (query-only; Scan unaffected — the check's first cut
  leaked into Scan and broke the scan suite, caught in-process before
  push). 7 new compat tests and 3 differential corpus steps (both engines
  agree: moto runs the same validator).

- **DynamoDB limits and pagination.** The moto audit's eighth tranche
  (`docs/semantic-audit-2026-11-06/dynamodb-iam.md`, findings 11 and the
  ListTables half of 15): `BatchGetItem` validates like moto — over 100
  keys in a table (`1 validation error detected: Value at
  'requestItems.<table>.member.keys' ...`), the 100-key cross-table cap
  ("Too many items requested for the BatchGetItem call"), duplicate keys
  ("Provided list of item keys contains duplicates") — and carries the
  always-on per-table `ConsumedCapacity` over requested keys.
  `ListTables` paginates (Limit default 100, `ExclusiveStartTableName`
  skip semantics with moto's unknown-name start-at-end, and
  `LastEvaluatedTableName` when more tables follow — Limit ABSENT caps
  at moto's default 100 and an unknown start name starts at the end
  (review round 2). Duplicate-key compares (batch get AND write) are
  member-order independent, moto's dict-equality shape (review round 2).
  8 new compat tests, 4 differential steps.

- **S3 tagging versioning and the storage-class contract.** The moto audit's
  seventh tranche (`docs/semantic-audit-2026-11-06/sqs-s3.md` findings
  13-remainder and 14): Get/Put/DeleteObjectTagging honor `versionId` (a
  delete-marker version answers 405 `MethodNotAllowed`, a missing version
  404 `NoSuchVersion`, a delete-marked key `NoSuchKey`), and PUT enforces
  moto's tag limits — more than ten tags (`BadRequest`: "Object tags cannot
  be greater than 10") and `aws`-prefixed keys (`InvalidTag`: "Your TagKey
  cannot be prefixed with aws:"). `x-amz-storage-class` is validated against
  moto's nine-class whitelist (400 `InvalidStorageClass`); GET and HEAD of a
  `GLACIER`/`DEEP_ARCHIVE` object without a completed restore answer 403
  `InvalidObjectState`, copying one answers 403
  `ObjectNotInActiveTierError`, and `RestoreObject` now books the restore
  marker that unblocks subsequent reads. 16 new compat tests and 7
  differential steps.

- **S3 conditional requests and the CopyObject contract.** The moto audit's
  sixth tranche (`docs/semantic-audit-2026-11-06/sqs-s3.md` findings 9 and
  10): GET/HEAD now evaluate If-Match, If-None-Match, If-Modified-Since and
  If-Unmodified-Since in moto's order — violated If-Match/If-Unmodified-
  Since answer 412 `PreconditionFailed` ("At least one of the pre-conditions
  you specified did not hold"), satisfied If-None-Match/stale
  If-Modified-Since answer 304; PUT honors If-Match (against the current
  object, `MissingKey` when absent) and `If-None-Match: *` rejects
  overwriting an existing object; DELETE honors If-Match. CopyObject: an
  in-place copy with no changing parameter answers 400 `InvalidRequest`
  (real AWS's full legality message — moto's CopyObjectMustChangeSomething),
  a missing source version answers 404 `NoSuchVersion` instead of
  `NoSuchKey`, and the response carries `x-amz-copy-source-version-id` for
  non-null source versions. 17 new compat tests; 9 differential corpus
  steps pin the shapes.

- **DynamoDB item semantics: key validation, expression operand typing, set
  equality, GSI membership.** The moto-semantic audit's fifth tranche
  (`docs/semantic-audit-2026-11-06/dynamodb-iam.md` findings 1, 4, 5, 6, 7,
  8, 10, 13 and the ConsistentRead half of 15), driven through the
  differential and the compat shard:
  puts now reject absent keys (`Missing the key {n} in the item`), key
  types outside the schema (`Type mismatch for key {n} expected: {E}
  actual: {A}`), empty string/binary key values, empty NS/SS sets and
  NULL-typed index keys — all with moto's exact texts, including moto's
  own hardcoded `Expected: S` in the NULL-index-key wording.
  Update expressions validate operand typing like moto's AddExecutor:
  `ADD` of a number onto a string attribute, a set onto a string, a list
  operand, or an empty set-operand all 400 with the real-AWS/moto
  wordings (the old twin overwrote the attribute and extended lists);
  DELETE that empties a set removes the attribute entirely instead of
  leaving a `{}` set; unresolved `#name` placeholders in update and
  condition expressions answer `ValidationException` with moto's
  "attribute name #x is not defined" text (real AWS — moto 500s).
  Set equality in conditions/filters is unordered and
  numeric-equal (`{"NS":["1"]}` matches `{"NS":["1.0"]}`), and number-set
  dedup follows real AWS numerically (moto's list membership is
  string-sensitive; live-probed and ledgered twin-preferred). GSI
  membership requires every index key attribute (items missing the range
  key no longer leak into Query/Scan). `ConsistentRead=true` on a GSI
  answers `Consistent reads are not supported on global secondary
  indexes`. GetItem now rejects overlapping projection paths with the
  real-AWS contract text (moto silently deduped them). 16 new compat
  tests, 9 ledger findings struck; two differential steps ledgered
  twin-preferred (`update_unresolved_name`, `get_item_duplicate_projection`).

- **S3 destruction and multipart fidelity: versioned `DeleteObjects`, part
  validation, `UploadPartCopy` ranges and 416 ranges.** The moto-semantic
  audit's fourth tranche, driven through the differential and the compat
  shard (moto 5.2.5 is the reference):
  `DeleteObjects` ignored versioning — it cleared every version and
  marker of each listed key unconditionally, destroying object history;
  it now mirrors single `DeleteObject` per entry (a versioned bucket
  books a delete marker, an explicit `VersionId` removes only that
  version, rows carry `VersionId`/`DeleteMarker`/`DeleteMarkerVersionId`,
  an empty entry list is `MalformedXML`, a never-written key books a
  marker like real AWS — moto does not, ledgered twin-preferred).
  `CompleteMultipartUpload` now parses the listed `<Part>` entries and
  validates like moto: existence + ETag match (`InvalidPart`), ascending,
  duplicate-free numbers (`InvalidPartOrder`), ≥5 MiB for every non-final
  part (`EntityTooSmall`), empty list → `MalformedXML`, and only the
  listed parts in listed order compose the object (previously
  everything uploaded, sorted by number, silently merged). `UploadPart`
  rejects `partNumber > 10000` (400 `InvalidArgument`) and `< 1` (404
  `NoSuchUpload`, moto's `set_part` branch); `UploadPartCopy` applies
  `x-amz-copy-source-range` as the python-clamped slice and recomputes
  the part ETag over the copied bytes; `AbortMultipartUpload` answers
  404 `NoSuchUpload` for an unknown `uploadId`; `ListParts` honors
  `max-parts`/`part-number-marker` with `IsTruncated`/
  `NextPartNumberMarker`. `GetObject` answers 416 `InvalidRange` for
  `bytes=-0` and `begin ≥ size` (moto's `_handle_range_header`) and
  200-full-body for `begin > end`. The S3 audit findings 7, 8, 11 and 12
  are struck in `docs/semantic-audit-2026-11-06/`; 17 new compat tests
  in `TestS3MultipartAndDeleteFidelity`.

- **DynamoDB's comparison operators are pinned by the compat suite.** A
  mutation test that dropped the less-than arm from `<=` (making
  `attribute <= value` reject smaller values) survived all 198 DynamoDB
  compat tests and the 52 unit tests — no check evaluated a comparison
  with values on both sides of the stored number. The new
  `TestComparisonOperators` pins all six operators (`=`, `<>`, `<`, `<=`,
  `>`, `>=`) with values above, below and on the boundary; it catches the
  mutation.

- **S3 listings ignored `encoding-type=url`** — boto3 sends it by
  default and url-decodes keys it reads back, so any key containing
  `%`, `+` or a space round-tripped to a different key. ListObjects
  v1/v2 now percent-encode Key/Prefix/Marker members and echo
  `<EncodingType>url</EncodingType>` when requested.
- **SQS ReceiveMessage always included the system `Attributes` map and
  `MessageAttributes`** — real AWS (and moto) return them only when
  `AttributeNames`/`MessageAttributeNames` ask, filtered to the
  requested names, with `MD5OfMessageAttributes` computed over exactly
  the filtered set.
- **DynamoDB `DeleteTable` answered a bare `{TableName, TableStatus}`
  stub**; real AWS (and moto) return the full table description with
  status `DELETING`.
- **DynamoDB `Query` with a wrongly-typed key value answered a silently
  empty page** (moto: 500 crash); real AWS types the key condition
  against the schema up front — now 400 `ValidationException` ("Condition
  parameter type does not match schema type").
- **IAM `DeleteUserPolicy` on a missing user or policy answered 200**;
  real AWS (and moto) raise `NoSuchEntity` (404).
- **SQS `SendMessage` accepted any body size and any DelaySeconds** —
  over-MaximumMessageSize bodies and per-message delays above 900 are
  rejected now (moto's exact wordings), and a nonzero per-message delay
  on a FIFO queue is rejected.
- **SQS `GetQueueAttributes` ignored `AttributeNames`** — it always
  returned every attribute and never rejected unknown names; it now
  projects the requested subset, answers empty when nothing is
  requested and raises `InvalidAttributeName` for unknown names.
- **DynamoDB table descriptions omitted
  `ProvisionedThroughput.NumberOfDecreasesToday`** and **SQS queue
  attributes omitted `SqsManagedSseEnabled`** — both real-AWS members
  the terraform AWS provider reads on refresh.
- **DynamoDB `CreationDateTime` rendered as a datetime string** — real
  AWS sends a JSON number (epoch seconds); the terraform provider's
  decoder failed on it ("expected Date to be a JSON Number").
- **SNS topics without an explicit policy answered no `Policy`
  attribute** — real AWS always carries an auto-generated default topic
  policy; the terraform provider unmarshals it unconditionally and died
  with "parsing policy: unexpected end of JSON input".
- **S3 GET/HEAD emitted the tag-count header as `x-amz-tag-count`** — a
  header name no SDK recognizes; real AWS's `x-amz-tagging-count` now.
- **S3 multi-range Range specs (`bytes=0-1,3-4`) produced a wrong 206
  partial body** (the old parse read end "1,3-4" and served a slice) —
  real AWS ignores the member and answers 200 with the full body.

- **The nightly parity run collects the parked `legacy-py-provider` suites
  again (71 failures per night since 2026-10-30).** The Oct 27 quarantine
  (`ddc41e54`) moved the 18 python-provider-era suites out of compat
  discovery, but `d8d183e3` made the directory collectible for collection
  hygiene and the nightly's `pytest tests/compatibility/` swept it back in:
  every feature those suites check (EC2 capacity-profile admin endpoints,
  `/_robotocore/ec2/fabricate`, the ECR docker registry, CBOR alarms, …)
  was never ported to the Rust twin, so the nightly went red and stayed red.
  `tests/compatibility/conftest.py` now ignores the parked directory in
  parent-dir discovery (nightly, `make compat-test`, bare pytest); run it
  directly (`pytest tests/compatibility/legacy-py-provider/...`) while porting.
- **.NET Lambda handler validation no longer needs the .NET SDK.**
  `execute_dotnet` checked `find_dotnet()` before the pure-string
  handler-format and assembly-name guards, so on machines without the SDK
  a malformed handler answered `Runtime.InvalidRuntime` (".NET SDK not
  installed") where real Lambda says `Runtime.HandlerNotFound`. The
  validation now runs first; the two dotnet unit tests that exercise the
  post-SDK paths also gained the file's standard
  `if !has_bin("dotnet") { return; }` guard.
- **An IAM unit test never ran.** `#[test]` was glued to the end of the
  doc comment on `instance_profile_createdate_is_stable_across_reads`,
  so the attribute was part of the doc text: the function compiled as dead
  code and the CreateDate-stability assertion was silently unchecked.
  It runs now (and passes).
- **`cargo clippy --workspace --all-targets -- -D warnings` (`make
  rust-lint`, the documented CI gate) failed with 39 errors** across the
  `cloudwatch`, `dynamodb`, `ecs`, `iam`, `kms`, `lambda`,
  `secretsmanager`, `rotocore` and `robotocore-rust` crates — needless
  borrows, `or_else(|_| Err(..))` constructs, doc-comment formatting (one
  `>10` rendered as a markdown blockquote, one `#[test]` swallowed by a
  doc comment), a dead duplicate `form_encode` and an over-precise
  DynamoDB magnitude literal (now the identical f64 value `1e126`).
  Behavior is unchanged; the gate is green.

- **CloudWatch answers Smithy RPC v2 CBOR requests.** Calls sent as
  `POST /service/GraniteServiceVersion20100801/operation/<Operation>` with
  `smithy-protocol: rpc-v2-cbor` and a CBOR body reached the CloudWatch
  handler with no operation name and failed with 400 `ValidationException`
  ("The operation  is not implemented"). The router now takes the service and
  operation from that path, the body is decoded from CBOR, and responses
  are CBOR-encoded with `smithy-protocol: rpc-v2-cbor`, using botocore's
  output shapes so timestamps go out as tag-1 epochs, blobs as byte strings
  and doubles/integers with the right major type. Errors name the model shape
  in `__type` (`com.amazonaws.cloudwatch#DashboardNotFoundError`) and carry the
  query code in `x-amzn-query-error`, so SDKs raise the modelled exception.
  Affected aws-sdk-go-v2 (and so the Terraform AWS provider) and the AWS SDK
  for .NET v4 (`AWSSDK.CloudWatch` 4.x); botocore and the `aws` CLI still use
  AWS JSON 1.0.
- **CloudWatch decodes gzip `PutMetricData` bodies.** The operation carries
  `requestcompression`: boto3 gzips bodies of 10 KiB and up, aws-sdk-go-v2
  every body. The gateway answered 200 and stored nothing; it now decodes
  `Content-Encoding: gzip` for CloudWatch before parsing (other services,
  S3 included, keep the body as sent).
- **CloudWatch `ListDashboards` returns `Size` as a number.** It was the
  body length as a string (`"105"`); the model says `long`.
- **DynamoDB unvalidated `TransactWriteItems`/`UpdateTable` shapes answer
  `ValidationException`.** The probe fills (required-only `{"TransactItems":
  [{}]}`, and one `GlobalSecondaryIndexUpdates` element carrying
  Update+Create+Delete) hit moto-crash mirror paths that rendered the raw
  werkzeug 500 HTML page; both now answer AWS's 400 `ValidationException`
  with moto's transcribed message text and commit nothing.
- **CloudWatch `GetMetricData` stat `Label` default and `ScanBy`.** A
  MetricStat query's `Label` defaults to `<MetricName> <Stat>` (was: the
  query Id), and `ScanBy` is honored with the real default
  `TimestampDescending` (was: ignored, always ascending).
- **S3 decodes `aws-chunked` upload bodies.** `PutObject`, `UploadPart` and
  replication stored streaming uploads as received, so objects kept the chunk
  headers, chunk signatures and checksum trailer. Bodies sent with
  `Content-Encoding: aws-chunked` or an `x-amz-content-sha256` of `STREAMING-*`
  (signed chunks, and unsigned chunks with a checksum trailer) are now decoded
  first; a body whose size disagrees with `x-amz-decoded-content-length` gets
  400 `IncompleteBody`. Affected the .NET SDK's default `PutObject` over plain
  HTTP and SDKs that stream checksummed uploads.
- **S3 validates the declared `aws-chunked` checksum trailer.** A trailer the
  request declared through `x-amz-trailer` is checked against the decoded data
  (`crc32`, `sha1`, `sha256`); a mismatch answers 400 `InvalidRequest` (real S3
  validates, moto skips the trailer region). `crc32c`/`crc64nvme` pass
  unverified and the checksum is not yet recorded on the stored object —
  `ObjectVersion` has no checksum slot; stored as a follow-up in
  `crates/s3/src/aws_chunked.rs`.
- **S3 accepts valid `x-amz-checksum-crc32` trailers.** The trailer check
  compared the declared value with the base64 of the CRC32's little-endian
  bytes, so every correct trailer got 400 `InvalidRequest` ("Value for
  x-amz-checksum-crc32 header is invalid.") and a byte-reversed one was
  accepted. It now uses the big-endian bytes, as S3 and the SDKs do
  (`hello world` is `DUoRhQ==`). Affected the AWS SDK for .NET's default
  `PutObject` and every `UploadPart` over plain HTTP, and SDKs streaming
  uploads with a CRC32 trailer. boto3 sends a trailer only over https, so the
  boto3-driven suites never exercised it.
- **CloudWatch `GetMetricData` returns MetricStat data.** Results were stored
  under the metric's namespace and name but looked up by query `Id`, so every
  `MetricStat` query came back with empty `Values` and `Timestamps`, and metric
  math expressions over them had no inputs. Results are now keyed by `Id`, so
  two queries on the same metric (for example `Average` and `Maximum`) get
  their own values. Queries with `ReturnData: false` feed expressions and are
  left out of `MetricDataResults`, as in moto and AWS.

## 2.0.2

The v2.0.1 follow-through: the review waves against the merged 2.0 tree end
with kinesis mappings that bind their stream position at attach time, a
CloudWatch alarm engine that notifies through SNS and Lambda exactly like the
real service, runtime-family executors riding the published image, and CI
lanes whose gates read the tree instead of an artifact.

### Kinesis ESM attach-time binding (2026-10-27)

- **kinesis/esm-attach** — `CreateEventSourceMapping` for a `LATEST` kinesis
  source registers the mapping on the stream synchronously (mirroring
  moto's push-registration, `moto/kinesis/models.py`
  `KinesisStream.lambda_event_source_mappings`), freezing one per-shard
  `AT_SEQUENCE_NUMBER` watermark at attach time: a pre-attach record is no
  longer replayed into the mapping and no post-attach record is lost to a
  poller's first tick. The watermarks ride the mapping record itself
  (`EventSourceMapping.kinesis_bound_watermarks`), LATEST-only — `TRIM_HORIZON`
  keeps its replay contract — and a binding that would overshoot a shard's
  live next sequence number (stream re-created, shard counters reset) is
  discarded, rebinding at first poll sight (stale-rebind).

### CloudWatch alarm engine (2026-10-27)

- **cloudwatch/alarms** — metric alarms evaluate on the PutMetricData path:
  the trailing `EvaluationPeriods` windows of `Period` aggregate with the
  alarm's statistic, `DatapointsToAlarm`/`TreatMissingData` decide between
  ALARM / OK / INSUFFICIENT_DATA / hold-in-place per the documented
  real-CloudWatch rules, and every actual state transition delivers the
  alarm's `AlarmActions` / `OKActions` / `InsufficientDataActions` through
  SNS and Lambda with the real CloudWatch `AlarmName`/`NewStateValue`/
  `NewStateReason`/`OldStateValue` notification envelope. moto 5.2.4 keeps
  alarms static — this is the twin mirroring the real service.
- **compat** — datapoint candidates now respect the alarm's dimension set
  (a datapoint matches when its dimension set contains the alarm's — the
  same subset predicate `GetMetricStatistics` filters with): two alarms
  watching the same metric in one namespace no longer cross-fire on each
  other's dimension splits.

### Runtime families and images (2026-10-27)

- **lambda/runtime-families** — native in-process executors for the managed
  families: `ruby*` runs through `which ruby`, `java*` through javac+java
  (the bridge compiles once per process), `dotnet*` through the dotnet CLI;
  nodejs 18.x/20.x/22.x prefer their versioned `node18`/`node20`/`node22`
  binaries with a plain-`node` fallback (divergence logged). `GET
  /_robotocore/runtimes` reports what the running server can actually
  execute.
- **images/boto3-bundle** — the Docker images ship the boto3 site-packages
  inside the bundled lambda runtime directory, so a deployed function's
  `import boto3` runs from the image itself without vendored packages
  (158MB → 202MB default image; the `runtimes` stage carries it along with
  the versioned node binaries).

### CI tree-truthfulness (2026-10-27)

- **ci/tree-truth** — the CI, parity, IaC and app-integration lanes run the
  twin built from the code under test through the new
  `.github/actions/start-twin-from-source` composite (compile + health-wait
  on the checkout), never the published image — a regression cannot pass a
  gate on a stale artifact.
- **parity/probe-freshness** — `make probe-freshness` fails the lane when a
  `probes/<svc>.json` corpus is older than the newest commit touching that
  service's implementation; it runs as the first step of `make parity`, and
  a port lane is not done until its own scratch twin has been re-probed and
  the manifest/coverage artifacts regenerated.
- **release/runtimes-stage** — the release lane's `runtimes` image build
  targets the renamed `runtimes` Dockerfile stage, so `:runtimes` really
  carries the node + ruby executor toolchain it claims.

### Review hardening (2026-10-27)

- **review/zip-bomb** — a crafted 2MB deployment zip could expand past
  250MB into the extraction dir on every invoke and fill the disk: all
  executor families now enforce a running decompressed-bytes budget — the
  `zip` crate's `extract_zip_into` for the custom-runtime path, the same
  bound inside the Python shim and the Node bootstrap (checked pre-entry
  against the central-directory uncompressed sizes, aborting with a
  non-zero exit before the bomb writes) — and the stdin-fed family
  executors carry a dedicated 6MB result window so a large handler response
  no longer truncates into their 128KB log tail.
- **review/alarms** — hardening pass over the alarm engine: a re-put
  PutMetricAlarm resets the state the way moto's backend constructs a
  fresh Alarm (newly-on-action alarms evaluate from the OK base the reset
  makes observable), a staged action delivery re-validates the alarm's
  current state before each ARN (a Lambda action re-entering the twin
  mid-pass can no longer let the outer pass publish a stale notification),
  and query-protocol integer members parse as numeric strings — the
  query wire encodes Period/EvaluationPeriods scalars as strings, where a
  bare `as_i64` silently degraded them to the API defaults.
- **review/esm** — hardening pass over the ESM engine: the LATEST bind
  watermarks live on the mapping record (state save/restore carries them;
  no publish-then-bind window for a poll tick to race), only `LATEST`
  sources bind and `TRIM_HORIZON` mappings retain their replay-from-zero
  delivery, and a stream re-created under an existing mapping re-derives
  its watermarks instead of pinning to a dead shard counter.

## 2.0.0

The Python 2.x line is retired: robotocore 2.0 is a **pure-Rust twin**
(axum gateway + the `rotocore` crate) — the server ships no Python, no
moto sidecar, and no second process. Nothing is bridged: 160 of 160
registered services answer natively with moto-fidelity recorded per op
(9,929 implemented of 10,391 botocore ops; 406 denies — every deny is a
recorded decision in `tooling/surface-absence.json`).

### Bedrock AgentCore (issue #371, 2026-10-26)

- **port/iss-agentcore** — Amazon Bedrock AgentCore served natively for the
  first time: `bedrock-agentcore-control` (code interpreters, agent
  runtimes + versions + endpoints, gateways + targets, memories with
  strategy CRUD, tags) and `bedrock-agentcore` (memory events CRUD with
  moto's exact validation messages, code-interpreter session
  Start/Get/Stop/List, derived ListActors/ListSessions) registered as the
  159th and 160th native services. Both botocore models sign with scope
  `bedrock-agentcore`, so one rotocore backend splits the (disjoint) URI
  families; the introspection table carries both labels.
- **Exceeds moto**: moto 5.2.4 implements no code-interpreter surface at
  all (every `*CodeInterpreter*` op answers its 501); the twin serves the
  full control CRUD and the session family, including the lazily-seeded
  pre-provisioned SYSTEM interpreter `aws.codeinterpreter.v1` (undeletable).
  Runtime/gateway/memory CRUD mirrors moto's pinned backend shapes, ids and
  ManagedState transitions 1:1.
- **Genuinely absent**: `InvokeCodeInterpreter` (its return shape is an
  event stream — `CodeInterpreterStreamOutput`, unbidirectional-servable
  here exactly as in moto), the memory-record and extraction-job families,
  browser sessions, runtime invocations, workload tokens and the
  evaluators/policies/identity-provider surfaces — all recorded as
  modeled 501 denies in the probe corpora.

### Upstream-parity wave (2026-10-26)

- **port/up-ec2** — `RunInstances` launches `MaxCount` instances instead
  of the MinCount-only bias (moto-vs-AWS bug, `getmoto/moto#10215`).
- **port/up-events** — event patterns apply nested patterns per element
  of an object array, fields never mixing across elements (moto PR
  `getmoto/moto#10360`, event-ruler "JSON Array Matching").
- **port/up-dynamodb** — `CreateTable`/`DescribeTable` return the
  WarmThroughput block (moto `table.py` defaults; Terraform provider
  polling, localstack #13140).
- **port/up-sqs** — batch entry Id validation across the three batch ops
  (moto PR `getmoto/moto#10346`) and the 60-second `PurgeQueueInProgress`
  throttle with HTTP 403 (moto `getmoto/moto#10234`, 5.2.4).
- **port/up-s3-markers** — object keys percent-decode exactly once for
  storage, listing and tokens (localstack discussion 54, ex localstack
  #13745); GET/HEAD on delete markers carry the marker headers and a
  marker-version GET answers 405 MethodNotAllowed (moto PR
  `getmoto/moto#10428`).
- **port/up-dynamodb2** — WarmThroughput on every
  GlobalSecondaryIndexDescription and in the UpdateTable response (moto
  `dynamodb/models/table.py`; `update_table` → `table.describe()`).
- **port/up-swarm6** — s3control `CreateAccessPoint` Tags + token model
  (moto 5.2.4 changelog), kinesis `ListStreams` Limit/NextToken paging
  (moto PR `getmoto/moto#10385`), fsx `DeleteFileSystem` raises
  FileSystemNotFound (moto 5.2.4 changelog), vpclattice listener trio
  ported from the botocore model.
- **port/up-events2** — `create_partner_event_source()` returns the
  EventSourceArn (moto 5.2.2) and `list_event_buses()` gains
  Limit/NextToken pagination (moto 5.2.3, PAGINATION_MODEL).
- **port/up-tinies-b** — wafv2 `GetWebACL` accepts an ARN (moto 5.2.0),
  rds MonitoringRoleArn/MonitoringInterval combination validation
  (`getmoto/moto#10137` + `#10212`), glue `GetConnection` HidePassword +
  `GetConnections` Filter (moto 5.2.4).
- **port/up-tinies-a** — transfer describe responses omit unset members
  (moto 5.2.3 `getmoto/moto#10068`), route53 alias record sets carry no
  TTL (moto 5.2.2 `getmoto/moto#10029`), acm CN-less import tolerance +
  request_certificate Options merge (moto 5.2.2 `getmoto/moto#9912` +
  `getmoto/moto#10030`).
- **port/up-ecs** — `RunTask` honors capacityProviderStrategy with moto's
  launch-type combination rejection (moto 5.2.3) and DescribeServices
  returns rolloutState/rolloutStateReason/failedTasks (moto 5.2.0
  changelog, `MOTO_ECS_SERVICE_FAILED_TASKS`).
- **port/up-cognito** — `RespondToAuthChallenge` PASSWORD_VERIFIER bound
  to the initiate_auth session (moto PR `getmoto/moto#10243`, for
  `getmoto/moto#7562`).
- **port/up-kin-cw** — kinesis put_record/put_records publish
  IncomingBytes/IncomingRecords to CloudWatch in-process via the
  cloudwatch ingest bridge (moto 5.2.4 changelog,
  `KinesisBackend._send_stream_metrics`).
- **port/up-ddb3** — dynamodb enforces the 409,600-byte item-size limit
  with AWS Number byte sizing (`getmoto/moto#10176`), iot lists cap pages
  at AWS's 100-item maximum (moto PR `getmoto/moto#10417`), sqs batch
  validation precedes queue existence (moto's response-layer order).
- **port/up-s3-post** — the S3 POST-form (browser presigned-POST) wire
  path: multipart parsing, SigV4 policy-signature verification and policy
  condition enforcement with content-length-range and the covered-field
  rule (localstack `presigned_url.py::validate_post_policy`, AWS S3 POST
  docs; verification secret pinned per the divergence table below).
- **port/up-sfn** — native JSONata for `QueryLanguage: JSONATA` states
  (AWS Step Functions JSONata docs, JSONata 2.0.6 subset) and the
  AWS-dialect JSONPath filter operators (moto issue `getmoto/moto#10078`
  with `#7825` singleton shapes and localstack's singleton-collapse fix).
- **fix wave (port/fx-\* and port/fx2-\*)** — after each adversarial
  review round, verification lanes re-derived lane claims against the
  moto 5.2.4 oracle (`/home/termag/.moto-venv`, stock PyPI 5.2.4 — the
  same upstream line the deployed fork pinned) and live probe
  corpora: `port/fx-sqs`, `fx-ddb`, `fx-ecr`, `fx-ecscog`, `fx-events`,
  `fx-iotvp`, `fx-kinlim`, `fx-s3`, `fx-sfn`, `fx-tinies2`, the ECR
  layer-upload lane `fx-ecrlayer` (InitiateLayerUpload /
  UploadLayerPart / CompleteLayerUpload + stored layers behind
  BatchCheckLayerAvailability; `GetDownloadUrlForLayer` mirrors moto's
  `NotImplementedError` absence with the 501 genuine-gap envelope), and
  the round-2 lanes `fx2-*`; plus this documentation/comment truth lane.
- CloudTrail → EventBridge events for elbv2/autoscaling/ec2 mutations
  (#347).
- SSM SendCommand InstanceIds records per-instance invocations (#347).
- Cognito per-pool JWKS, RS256-signed tokens and OIDC discovery (#347).
- x-era Powertools redundant-parentheses fix (#283, verified at tip).

### Documented divergences in 2.0.0

- Paginators mint no `parameterChecksum` and validate none (see the
  last row below for what moto does).
- ACM: the first-SAN DomainName fallback for CN-less imports is not
  implemented (stays DomainName `""` / Subject `CN=`).
- S3 SigV2 POST signatures are accepted unverified (any secret passes).
- Cognito auth flows do not model the MFA challenge arms.
- Step Functions JSONata is a deliberate dialect subset (see
  `crates/stepfunctions/src/jsonata.rs`, "Deliberately not covered").
- S3 POST-upload SigV4 verification pins the signing secret to `test`
  (AGENTS.md "Endpoint & credentials" exception row).
- The 38-significant-digit cap is not enforced in DynamoDB Numbers
  (shared with moto).
- The fx-lane paginator token families (list_event_buses, kinesis
  ListStreams, s3control access points, the iot PAGINATION_MODEL lists,
  vpclattice list_listeners) mint no `parameterChecksum` and do not
  validate one — moto's paginator validates a checksum over the
  non-pagination kwargs and answers `Invalid Token: Input inconsistent
  with page token` even with `fail_on_invalid_token: False`
  (moto/utilities/paginator.py:115); moto's s3control paginators
  fail_closed (`fail_on_invalid_token: InvalidNextTokenException`, which
  the twin mirrors for undecodable tokens only). Unrelated to that
  family: the twin's `ds` paginator REQUIRES and validates moto's
  checksum, `mediapackagev2` mints one, and `cloudhsmv2` mints
  `parameterChecksum: 0` — mirroring each service's moto shape.

### Added

- **Full lambda language support.** python/nodejs/custom run in-process;
  every official AWS runtime image (python, nodejs, java, dotnet, go,
  ruby, provided) executes under `LAMBDA_EXECUTOR=docker`; EventBridge
  scheduled rules fire; ESM carries MessageAttributes + FilterCriteria
  operators; Task dispatch fans out to sqs/sns/dynamodb/states.
- **Two-image release model:** tiny distroless default (python-family
  runtimes in-image), Debian-slim `runtimes` (+node/ruby) and
  `java-and-dotnet` variants (OpenJDK 21 + .NET SDK 8).
- **Real security primitives:** KMS re-keyed to true AES-256-GCM
  ciphertext blobs with the moto wire layout and `EncryptionContext`
  bound as AAD; IAM policy evaluation (Effect/NotAction/conditions/
  variables/permissions-boundaries/cross-account combining).
- **Business-fidelity gates are machines, not docs:**
  `make parity` = probe-freshness → parity → coverage-gate (the error
  census is a live wire census run manually at wave boundaries), where
  probe corpora may not lag their implementations and every recorded deny
  must live-verify 501 `NotImplemented` (crash mirrors verified
  byte-exact against the moto fork).

### Changed

- The workflow modernization drops the python lanes; the
  `java-and-dotnet` image variant publishes alongside `:latest` and the
  version tag from the release lane (the standard image IS the `runtimes`
  stage).



### Fixed


### Fixed: crashed probe rows now match moto's exact wire behavior

Triaged the committed probe artifacts' HTTP-500 rows against the moto
line that is robotocore's parity source (the JackDanger fork at
moto-5.1.23.dev then; today's oracle in `~/.moto-venv` is stock moto
5.2.4 from the same upstream line) op-by-op. Two moto-crash classes and one
twin-only divergence:

- **Ses un-routed operations were unreadable to XML SDKs.** The 16 SES
  operations the moto fork does not route (identity policies, tracking /
  delivery options, `SendBounce`, rule repositioning, ...) fell through to
  the gateway's JSON 501 document, which a query-protocol (XML) client
  cannot parse and therefore surfaced as a `500_error` crash row. The ses
  module now answers the twin-wide canonical 501 itself, in the
  query-protocol envelope: `NotImplemented: The <snake_op> action has not
  been implemented`, matching moto's `call_action` message.
- **Moto's own unhandled exceptions are now served moto-identically.**
  moto's unguarded `KeyError` / `AttributeError` / `ValueError` escapes
  leave the handler and tumble to the werkzeug server, which answers a
  plain HTML 500 page — no AWS envelope at all. Crash-faithful rows now
  render those exact bytes (`rotocore::proto::moto_crash_response`) for
  elb (`Register/DeregisterInstancesFromLoadBalancer`,
  `Attach/DetachLoadBalancerFromSubnets`,
  `Describe/ModifyLoadBalancerAttributes` when the load balancer is
  missing), athena (`GetNamedQuery`, `Get/StopQueryExecution`), dms
  (invalid filter names, `ListTagsForResource` selector misuse),
  emr (`SetTerminationProtection`, `SetVisibleToAllUsers`,
  `TerminateJobFlows`, unknown-instance-group paths), emrcontainers
  (malformed `containerProvider` bodies, bad next tokens), panorama
  (unknown devices), s3control (`PutBucketVersioning` — moto indexes
  `["PutBucketVersioningRequest"]` on a body whose root is always
  `VersioningConfiguration`).
- **Two elb crashes were twin-only and are now fixed** to moto's modeled
  behavior: `ApplySecurityGroupsToLoadBalancer` validates security groups
  through the EC2 loopback before the load-balancer lookup (moto raises
  `InvalidSecurityGroupError` → `ValidationError`; the loopback probe also
  used an EC2 filter encoding that never matched, so every id counted as
  existing), and `DescribeLoadBalancerPolicies` raises the modeled
  `LoadBalancerNotFound` like moto's `describe_load_balancers`.
- Unchanged-by-design rows: `resource-groups` tag-sync tasks (the twin
  already serves moto's byte-exact werkzeug page), `workspaces` unknown-id
  `InternalError` mirrors (recorded in probes and pinned by the compat
  suite), and the `connect` module's codified 501/`InternalError` surface
  for operations moto never routed.
- Probe artifacts (`probes/`) re-run through the probe runner for
  elb, ses, athena, dms, emr, emrcontainers, panorama, s3control and
  bedrock-runtime: ses drops from 16 crashed rows to
  16× `not_implemented` and elb from 8 to 7 (its kept crash rows now show
  moto's unparseable-HTML observables), while the 500 rows it keeps are
  byte-shape identical to what the moto server serves. `scripts/coverage.py`
  regenerated `tooling/coverage.json` and advanced the
  `tooling/coverage-budget.json` ratchet (`covered 9458/10268`, gate OK).

## 2026.10.19 (shipped in 2.0.0)

### Added: native EMR backend on the pure-Rust server

EMR moved from the moto sidecar to a native `rotocore` backend
(`rotocore/src/services/emr.rs`). The repo's botocore data pins EMR to the
JSON wire (`jsonVersion 1.1`, target-prefix `ElasticMapReduce`), so the
backend speaks JSON, not query-XML.

- 52 of the 60 spec operations are implemented: cluster lifecycle
  (RunJobFlow/Describe/List/Terminate/tags/visibility/concurrency), steps
  (Add/Describe/List/Cancel), instance groups and instance fleets, bootstrap
  actions, Auto-Scaling policies, managed-scaling and auto-termination
  policies, security configurations, block-public-access configuration,
  studios and studio session mappings, notebook-execution accessors,
  persistent app UIs, release labels, and per-release supported instance
  types (data embedded from moto's resource files).
- 8 operations deny with moto's exact `NotImplemented` document
  (`The <op> action has not been implemented`, HTTP 501):
  ListStudioSessionMappings, SetKeepJobFlowAliveWhenNoSteps,
  SetUnhealthyNodeReplacement, GetClusterSessionCredentials,
  GetPersistentAppUIPresignedURL, GetOnClusterAppUIPresignedURL,
  StartNotebookExecution, UpdateStudio.
- Error shapes mirror moto exactly, including its quirks: unknown clusters
  answer `InvalidRequestException`/`NoSuchCluster`, a few moto dict reads
  escape as KeyError → `InternalError` (500), keyword-form exceptions render
  the fallback message "An unspecified service error occurred", and the
  studio-session-mapping lookup keys interpolate an absent IdentityId as the
  string `"None"`.
- `test_emr_compat.py` holds 74 pass / 7 fail with the fail set identical to
  the moto-sidecar baseline; `tests/moto_impl/test_emr_lifecycle.py` passes
  11 / fails 5, matching the sidecar baseline exactly.

#### Migration

EMR calls to the Rust server no longer round-trip through the moto sidecar;
state is in-memory and per-(account, region) as before. `Instances.
InstanceFleets` on `RunJobFlow` stays a no-op (moto parity — fleets are
created with `AddInstanceFleet`).

## 2026.5.14 (shipped in 2.0.0)

### Added: state save/load/reset on the pure-Rust server

The Rust server now speaks the Python server's state-management surface:

- `GET|POST /_robotocore/state/save` — `{name, path?, services?}`; with a
  `path` writes `<path>/<name>.json` (unnamed: `<dir>/robotocore_state.json`),
  without one keeps an in-memory named snapshot; responses carry
  `{status: "saved", path, services}`.
- `POST /_robotocore/state/load` — `{name, path?, services?}`; restores from a
  saved file or an in-memory snapshot (`{status: "loaded"}`, or
  `{status: "no_state_found"}` when absent).
- `POST /_robotocore/state/reset` — clears every native service's state
  (`{status: "reset"}`).
- `GET /_robotocore/state/snapshots` (also `/robotocore/state/snapshots`)
  — lists in-memory named and versioned snapshots.
- `POST /_robotocore/state/snapshots/save|load` — versioned named snapshots
  (each save appends a revision; load restores a chosen or the latest one).
- `GET /_robotocore/state/export`, `POST /_robotocore/state/import` — JSON
  dump/reload channel (`native_state` envelope).

Every native service crate exposes a `snapshot_json` / `restore_json` /
`reset` surface (serde derives + lock-tolerant helpers keyed by
`account|region`), wired through a central registry built from the same
handler instances the wire path uses. File writes are atomic (temp +
rename). This is the last gateway feature the Python branch provided that
the Rust port lacked; the state/persistence/concurrency compat suites pass
at parity (20/20).

#### Migration

State endpoints previously returned `NotImplemented` on the Rust server;
they are now live. `POST /state/reset` wipes native service state for the
whole process (including cross-service handler instances), matching
`docker restart` semantics; callers that used the endpoint for
test-isolation must switch to unique account ids.

### Fixed: deployed-API invocation through the Rust gateway

Proxied (moto-sidecar) requests previously dropped the request path (they
arrived as `POST /`), which broke rest-json/rest-xml services such as API
Gateway resource/configuration calls with `501 NotImplemented`. The proxy
now forwards the original path + query and the `x-robotocore-service`
header. `/restapis/{api}/{stage}/_user_request_/{path}` invocations are
served by a rust-side executor that reads the deployed integration config
from the sidecar and dispatches `AWS_PROXY` integrations into the native
lambda crate, mirroring the Python executor.

## 2026.10.12 (shipped in 2.0.0) (python-era server)

IAM's policy simulator answered `allowed` for every action no matter what policies it was
given. `SimulateCustomPolicy` and `SimulatePrincipalPolicy` now evaluate those policies with
the IAM policy engine, so tests that ask the simulator "can this principal do X?" get the
answer AWS would give.

### Changed

- **`SimulateCustomPolicy` / `SimulatePrincipalPolicy` evaluate policies.** Results carry
  `allowed`, `explicitDeny` or `implicitDeny` (explicit Deny wins; a permissions boundary limits
  allows and is reported in `PermissionsBoundaryDecisionDetail`), `MatchedStatements` naming the
  source policy, `MissingContextValues` for condition keys a matching statement needed but
  `ContextEntries` did not supply, and one result per action and resource with
  `ResourceSpecificResults` when `ResourceArns` is given. `ResourcePolicy` is evaluated against
  `CallerArn`, a `ResourceOwner` in another account requires both sides to allow, and
  `MaxItems`/`Marker` paginate. `SimulatePrincipalPolicy` gathers a user's, group's or role's
  inline and attached managed policies (AWS-managed included), a user's group policies, and the
  attached permissions boundary; a missing principal returns `NoSuchEntity` (404) and a malformed
  input policy returns `InvalidInput` (400).

### Fixed

- **IAM policy wildcards and negated conditions.** `?` in an `Action` or `Resource` pattern
  matches exactly one character, as in AWS, instead of only a literal `?`. A negated condition
  operator (`StringNotEquals`, `StringNotLike`, `ArnNotLike`, `NotIpAddress`, ...) whose key is
  absent from the request is satisfied, per AWS's documented semantics; it previously never
  matched. This also applies to `ENFORCE_IAM=1` request enforcement.

#### Migration

Simulator calls that used to return `allowed` unconditionally now return `implicitDeny` or
`explicitDeny` when the policies do not grant the action. Note that with no `ResourceArns` the
simulated resource is `*`, which only statements with `"Resource": "*"` match. Under
`ENFORCE_IAM=1`, a Deny statement guarded by a negated operator now applies when the request
lacks the condition key.

## 2026.10.10 (shipped in 2.0.0) (python-era server)

### Added

- **SQS long polls stop starving other services.** `ReceiveMessage` waits run on a
  dedicated bounded pool (`SQS_LONGPOLL_THREADS`, default 16) instead of the shared
  default executor, so long polls can no longer queue every other service's work
  behind 20-second waits.
- **Auto-save never stalls the event loop.** Under `PERSISTENCE=1` the debounced
  snapshot runs on a worker thread (as `/state/save` already did); a request no
  longer wedges every other in-flight call behind a full state dump.
- **Unroutable requests get a `hints` list.** The 400 for requests whose AWS service cannot be
  resolved now names every routing cue the request carried — a bare unsigned `?Action=…` call
  learns that query-protocol services share that shape and that a SigV4 credential scope (or a
  service path) is what would route it; AGENTS.md documents it so agents do not count it as a
  service absence (only 501 `NotImplemented` is a gap).
- **Comprehensive health reporting.** `/_robotocore/health` and `/_localstack/health` report
  `running` or `disabled` per service (honouring the `SERVICES` env filter), so LocalStack-style
  tooling gating on health does not proceed into 501s.
- **`scripts/local-ci.sh`** — local replication of CI's lint/unit/integration/compat/cross-service/
  parity gates, with the live-server stages booting their own fresh robotocore on a private port.
- **`/_robotocore/config` reports `version`.** AGENTS.md and README direct agents at the
  endpoint for the emulator version; the field was previously absent from the payload.
- **`POST /_robotocore/ec2/capacity` validates its numeric fields and answers 400 with the
  field name**; `SQS_LONGPOLL_THREADS` tolerates a bad value (warn + default) so one wrong env
  var cannot brick server boot.

### Fixed

- **Cross-account in-memory stores were region- (or name-) keyed.** CloudWatch log metric
  and subscription filters, SESv2 email templates, X-Ray encryption config and resource
  policies, Kinesis `GetRecords`/shard iterators, Lambda event source mappings, Step
  Functions SQS/SNS integrations, EventBridge connections/API-destinations/endpoints,
  Firehose S3 delivery, and SQS delete/purge behavioral cooldowns all now key state by
  `(account_id, region)` (plus the entity name where multiple of one exist per queue). A
  second account in the same region no longer reads account A's filter destinations,
  template HTML, KMS key ids, or policy documents — and cannot overwrite or delete them.
- **CloudFormation XML escapes caller values.** Stack names, parameter/tag values and
  error messages were emitted into `DescribeStacks`/`ErrorResponse` verbatim, so an `&` in
  a parameter produced a document botocore could not parse. Rekognition face stores take
  a re-entrant lock so concurrent SearchFace/DeleteFace cannot mutate mid-iteration.
- **Moto snapshot restores keep Lambda functions.** moto's LambdaStorage holds functions
  in a `WeakValueDictionary` whose closures cannot pickle — the save loop skipped the
  whole `lambda` backend while `metadata.json` still claimed it. The restricted pickler now
  reduces WeakValueDictionaries to a live-entry snapshot and rebuilds them on load.
- **Tenant-level state reach**: the boot state component registers S3 (CORS, lifecycle,
  object-lock, legal-hold, logging, directory buckets) and Lambda (event source mappings,
  function URLs) save/load hooks; restarting with `ROBOTOCORE_STATE_DIR` previously reset
  those configs while queues/functions/buckets restored.
- **Considering AWS shape**: S3 `ObjectCreated` notifications carry the stored object's
  real size (moto's PUT response is empty so the header scrape read 0), the six sub-resource
  config handlers answer 404 `NoSuchBucket` like AWS (configs previously attached to
  nonexistent buckets leaked across accounts), the website 404 body escapes decoded keys
  and the `AssumeRole`/SAML paths register their minted ASIA keys so assumed-role calls
  resolve role policies under `ENFORCE_IAM=1` instead of implicit-denying.
- **Lambda account code-size accounting** releases on delete and replace-of-old, and
  `CodeStorageExceededException` answers 400 `CodeStorageExceededException` instead of
  500 `ServiceException`. Capacity chaos overrides honor their scope (instance type/AZ)
  at every consumption site, so a compat shard's synthetic override cannot inject
  `InsufficientInstanceCapacity` into an unrelated parallel worker's launches.

### Fixed

- **Provider crashes answer the AWS error contract.** A raise inside a native provider, the moto
  bridge, or a response handler used to escape every try/except and surface as Starlette's
  plain-text `Internal Server Error`; it now routes through the error normalizer.
- **500 responses use AWS's standard `InternalError`/`InternalFailure` codes** instead of leaking
  the Python exception class name; the specific exception stays in the `x-robotocore-diag`
  header — whose values are now ASCII-fenced (non-latin-1 exception text previously crashed the
  response encode and turned a 4xx into a 500).
- **JSON-protocol client errors stop producing 500s.** A body that json cannot decode answers
  400 `ValidationException`, and a JSON-protocol call missing `X-Amz-Target` answers
  400 `InvalidAction` — both previously crashed moto handlers (KeyError) and surfaced as 500.
- **Moto-bridge dispatch misses vs crashes are distinct.** A missing moto route keeps the 501
  `NotImplemented` contract ("only 501 is a gap"); other dispatch errors answer the 500
  contract with the diagnostic header, and moto's own error content type (XML with
  `X-Amzn-ErrorType`) is mirrored instead of declared JSON.
- **Unresolved-vs-failed health.** Services disabled by the `SERVICES` env filter report
  `disabled` in both health surfaces (was `running`/`available` regardless).
- **`@connections` API answers 405 with `Allow`** for methods other than GET/POST/DELETE (the
  handler previously fell through and crashed the caller with a None response).
- **Under `ENFORCE_IAM=1`, an unreachable IAM backend answers 500** with the diagnostic header
  instead of a 403 `AccessDenied` that blamed the caller for an emulator fault.
- **Unsigned form-encoded posts route to STS only for STS operations** (the one service AWS
  documents unsigned calls for); other unsigned form POSTs reach the unroutable 400 hints.
- **Chaos-injected errors and SQS error messages escape XML bodies** so `<` or `&` in a fault
  rule or exception text is readable output rather than a malformed document that the client
  cannot parse.
- **Validate fault rules on create**: an invalid operation regex in a chaos payload answers
  400 with the reason instead of crashing the admin route.

## 2026.10.8 (shipped in 2.0.0) (python-era server)

### Added

- **IPAM pool/scope filters honour `*` and `?` wildcards** in `DescribeIpamPools` and
  `DescribeIpamScopes` filter values, case-sensitive and any-of-the-list as AWS does, so Terraform
  data-source lookups that send `description=*…*` find their pool.
- **Tag filters on IPAM pools read the tag store correctly** — a tagged pool previously crashed
  the filter path (`TaggedEC2Resource.get_tags()` returns describe_tags dicts, not tag objects).

### Fixed

- **Routes report CoreNetworkArn.** `CreateRoute` and `ReplaceRoute` accept and echo
  `CoreNetworkArn` (Cloud WAN routing), so snapshot-driven IaC tools no longer see the
  route attribute as null after a write and re-propose in-place updates every plan.
- **VPC endpoint read-back reports ServiceRegion.** `CreateVpcEndpoint` accepts and echoes
  `ServiceRegion` (defaulting to the endpoint's own region), so snapshot-driven IaC tools no
  longer see the attribute as null after a write and force endpoint replacement on every plan.
- **VPC endpoint read-back reports IpAddressType and DnsOptions.** `CreateVpcEndpoint`
  and `ModifyVpcEndpoint` now accept and echo `IpAddressType` (default IPv4, response
  casing normalized) and `DnsOptions`/`DnsRecordIpType`, so snapshot-driven IaC tools no
  longer see the fields as unknown after every write and force endpoint replacement.
  An omitted `VpcEndpointType` also defaults to `Gateway` as AWS reports it; gateway
  endpoints correctly carry neither field. A security group deleted while still
  referenced by an endpoint no longer crashes the Describe read-back.
- **State snapshots load again with a Cognito user pool present.** The restricted
  unpickler rejected `joserfc` key classes (moto's cognito-idp stores the pool's signing
  key as a JWK), so every snapshot load failed with `_DisallowedClassError` — restore,
  pods and snapshot flows returned 500.
- **`ExecuteStatement` on a syntactically invalid PartiQL statement answers 400
  `ValidationException`** instead of crashing moto's parser (which surfaced as a 500
  InternalError). moto advanced to that commit.

## 2026.10.6 (shipped in 2.0.0) (python-era server)

### Added

- **Deterministic account ids for Organizations `CreateAccount`.** `POST
  /_robotocore/organizations/account-ids` (or `ROBOTOCORE_ORG_ACCOUNT_IDS=<json file>`) with
  `{"emails": {"<email>": "<12-digit id>"}, "names": {"<name>": "<id>"}}` makes `CreateAccount`
  assign that id instead of a random one, so an existing organization can be replayed into
  robotocore from its Terraform with every account keeping its id. `GET` returns the registered
  counts. Unregistered accounts still get random ids.

- **STS-issued credentials act in the role's account.** Calls signed with an `ASIA…` key from
  `AssumeRole` into `arn:aws:iam::<target>:role/X` (and IAM-user `AKIA…` keys) now resolve to the
  account that owns the key, as in AWS. Previously every such call fell through to the default
  account `123456789012`, so Terraform providers with `assume_role` plus `allowed_account_ids`
  failed with "AWS account ID not allowed" and resources landed in the wrong account.

#### Migration

Clients that assumed a role and then relied on resources appearing in `123456789012` will now find
them in the role's account instead.
- **State persistence keeps SSM and KMS.** The save loop skipped every service backend that
  failed to pickle, so SSM parameters (stored in moto `defaultdict`s with lambda or custom-init
  factories) and KMS keys (cryptography private-key objects) silently vanished across restarts.
  The pickler now rebuilds such maps with equivalent factories, preserves `defaultdict` subclasses
  like moto's `ParameterDict`, and round-trips private keys as PKCS#8 DER.

#### Migration

Snapshots taken before this release are missing SSM and KMS data; re-create those resources
after upgrading.
- **S3 bucket sub-resources accept a trailing slash.** aws-sdk-go-v2 (Terraform) sends path-style
  bucket requests as `/bucket/?cors=`; the native CORS, lifecycle, object-lock, legal-hold and
  logging handlers rejected that with `400 Bad Request`, so every `aws_s3_bucket` refresh failed
  on `GetBucketCors`. They now treat it as a bucket-level request (`404 NoSuchCORSConfiguration`
  when unconfigured).
- **S3 lifecycle configurations round-trip losslessly.** Rules are stored as written, so
  `NoncurrentVersionTransition`, `NewerNoncurrentVersions`, `Filter/And`, `ObjectSizeGreaterThan`
  and `ObjectSizeLessThan` come back from `GetBucketLifecycleConfiguration`. The
  `x-amz-transition-default-minimum-object-size` header is stored on Put and returned on Get/Put
  (default `all_storage_classes_128K`). Fixes Terraform's "Provider produced inconsistent result
  after apply" on `aws_s3_bucket_lifecycle_configuration`.
- **Organizations invitations work across accounts.** The invited account now sees the handshake
  (`ListHandshakesForAccount`, `DescribeHandshake`) and can `AcceptHandshake`/`DeclineHandshake`
  it; accepting an `INVITE` joins the account to the organization (`JoinedMethod: INVITED`), so
  the member's `DescribeOrganization` (Terraform's `data.aws_organizations_organization`) returns
  the organization instead of `AWSOrganizationsNotInUseException`. Organizations is now a native
  provider.
- **RAM shares work across accounts.** `GetResourceShares` and `ListResources` with
  `resourceOwner=OTHER-ACCOUNTS` (previously `501 NotImplemented`) return shares from other
  accounts whose principals cover the caller -- its account id or IAM ARN, its organization, or any
  OU on its path to the root (nested OUs included). Well-formed ARNs of every shareable type
  (including `ec2:ipam-pool` and ACM PCA `certificate-authority`) can be shared, and OU principals
  validate when the owner is a member account. RAM is now a native provider.
- **IPAM pools behave like an organization-wide IPAM.** `DescribeIpamPools` applies `Filter.N`
  (`description`, `locale`, `address-family`, `ipam-scope-id`, `owner-id`, `tag:*`, ...; Moto
  ignored filters) and includes pools shared with the caller through RAM, with `OwnerId`.
  `CreateVpc` with `Ipv4IpamPoolId` + `Ipv4NetmaskLength` allocates the first free block of the
  pool's provisioned space (own or shared) instead of failing with "Value (None) for parameter
  cidrBlock is invalid", and records the allocation. `DescribeIpamScopes` honours `IpamScopeId.N`
  and `Filter.N`, and returns `IpamScopeArn`.

- **SNS query-protocol responses are XML-escaped.** Attribute values, list members and error
  messages containing `&`, `<` or `>` (e.g. an HTTPS subscription endpoint with a query string)
  produced malformed XML that SDKs could not parse.
- **SNS `DisplayName` defaults to empty**, as in AWS, not to the topic name (Terraform showed a
  perpetual `display_name` diff on every `aws_sns_topic`).

#### Migration

`GetTopicAttributes` on a topic created without `DisplayName` now returns `""` instead of the
topic name.

- **CloudWatch over Smithy RPCv2 CBOR serves every operation.** aws-sdk-go-v2 (Terraform) speaks
  `rpc-v2-cbor` to CloudWatch; operations without a native handler (`PutMetricAlarm`,
  `DescribeAlarms`, `DeleteAlarms`, tagging, ...) returned `501 NotImplemented`. They are now
  bridged to Moto via AWS JSON 1.0 with model-driven timestamp/blob conversion; operations absent
  from the CloudWatch model return `UnknownOperationException`.

- **`GetFunctionCodeSigningConfig` on a function without one returns 200** with an empty
  `CodeSigningConfigArn`, as AWS does, instead of `404 ResourceNotFoundException`. Terraform reads
  it on every `aws_lambda_function` refresh, so every Lambda refresh failed.
- **Lambda layers resolve across accounts.** `GetLayerVersion` and `GetLayerVersionByArn` with
  another account's layer ARN resolve in the owning account (layer permissions are not modelled),
  so a function can reference a vendor's published layer.

#### Migration

Code that expected `GetFunctionCodeSigningConfig` to raise for an unconfigured function now
receives an empty ARN.

- **EventBridge keeps what you set.** `PutRule` stores `RoleArn` and creation-time `Tags`, and
  `DescribeRule` returns `RoleArn`/`CreatedBy`; `PutRule` on an existing rule updates it in place
  instead of dropping its targets. `CreateEventBus` stores `Description`, `KmsKeyIdentifier`,
  `DeadLetterConfig` and `Tags`, `DescribeEventBus` returns them, and `UpdateEventBus` is native.
  Fixes perpetual `role_arn`/`tags` diffs on `aws_cloudwatch_event_rule`/`aws_cloudwatch_event_bus`.

#### Migration

`PutRule` on an existing rule no longer removes the rule's targets, matching AWS.

- **SSM service settings are stored.** `UpdateServiceSetting` persists the value per account and
  region, `GetServiceSetting` returns it (`Status: Customized`) and accepts the setting's ARN as
  `SettingId` (previously an ARN nested in an ARN), and `ResetServiceSetting` restores the default.
- **`GetParameter` with another account's parameter ARN** resolves in the owning account (resource
  policies / RAM sharing are not modelled), so cross-account parameter reads work.

- **Hosted zones carry `Features.AcceleratedRecoveryStatus`** and `UpdateHostedZoneFeatures` is
  native. Terraform AWS provider >= 6.33 crashed reading a hosted zone without it.
- **`GetDNSSEC` returns the zone's key-signing keys and its signing status** (enable/disable is now
  tracked), and zone ids are normalized across KSK operations, so Terraform's
  `aws_route53_key_signing_key` waiter no longer times out.

- **`DescribeRegions` lists only the caller's partition** (`aws`, `aws-us-gov` or `aws-cn`), as AWS
  does. Moto listed GovCloud and China regions to commercial callers, so configurations that
  iterate over `data.aws_regions` built providers for regions outside their partition.
- **The VPC endpoint service catalog includes** `oidc-eks`, `sqs-fips`, `ec2-fips`,
  `acm-pca-fips`, `eks-fips` and `sts-fips`, so `data.aws_vpc_endpoint_service` lookups for them
  resolve.

- **Cognito `DeleteResourceServer`** is implemented (previously `501`), so Terraform can replace or
  destroy `aws_cognito_resource_server`.
- **EKS pod identity associations return `disableSessionTags` and a stable `externalId`**, so
  `aws_eks_pod_identity_association` no longer re-plans right after a clean apply.
- **`DescribeDBEngineVersions` serves a broader catalog** with prefix version matching (`16`
  matches `16.x`), `Filters` (e.g. `engine-mode`) and `DefaultOnly`, so `data.aws_rds_engine_version`
  lookups resolve.
- **EC2 fabrication admin plane (`POST /_robotocore/ec2/fabricate`).** Some real estates reference
  resources by a literal id the AWS wire protocol cannot mint (a peer VPC created outside Terraform,
  for example). The endpoint creates a real Moto-backed VPC with a caller-determined id in a chosen
  account and region, so `CreateVpcPeeringConnection` and every lookup that validates the referenced
  object behave as they would against the original environment. Idempotent: an already-existing id
  is returned in `skipped`, not duplicated.

- **AWS-managed IAM policies are attachable.** Naming `arn:aws:iam::aws:policy/...` in
  `AttachRolePolicy`/`AttachUserPolicy`/`AttachGroupPolicy`, `GetPolicy`, `GetPolicyVersion` or a
  permissions boundary now materializes that policy in the caller's account from moto's bundled
  catalog (plus a small supplement for newer policies), as it exists in every AWS account.
  `ListPolicies(Scope=Local)` is unchanged; `ListPolicies(Scope=AWS)` only lists policies that
  have been referenced.
- **`SetSecurityTokenServicePreferences` is reflected in `GetAccountSummary`**
  (`GlobalEndpointTokenVersion` 1 or 2), so `aws_iam_security_token_service_preferences` no longer
  shows a perpetual diff.

## 2026.8.26

### Changed

#### moto pinned to the fork's `robotocore/all-fixes` branch

`pyproject.toml` already resolved moto from `JackDanger/moto @ robotocore/all-fixes`,
but the `vendor/moto` submodule and `uv.lock` were still pinned to a commit on the
fork's `master` — a separate lineage that `all-fixes` does not contain. Since the
Docker build installs moto from the submodule (`moto = { path = "vendor/moto" }`),
the published image and the dev environment were resolving different moto trees.

All three now track `all-fixes` (moto `5.1.23.dev0` → `5.2.4.dev0`), and
`.gitmodules` records the branch so `git submodule update --remote` follows it.

##### Migration

`all-fixes` carries moto's migration from Jinja response templates to
modeled-shape serialization, so responses across many services are now closer to
the AWS wire format. Two behaviour changes are worth calling out:

- **Many previously-unimplemented operations now work.** Connect alone gained 117:
  operations that returned `501 NotImplemented` now either succeed or raise
  `ResourceNotFoundException` for unknown IDs, as AWS does. If your tests assert
  on `NotImplemented` for an operation, re-check it.
- **AWS Panorama is gone.** Upstream getmoto removed the deprecated service
  (getmoto/moto#10085). Panorama operations return `NotImplemented`.

### Removed

#### AWS Panorama

Deregistered. AWS discontinued the service and upstream getmoto removed its
implementation (getmoto/moto#10085), which the pinned `robotocore/all-fixes`
branch picks up. `panorama` is gone from the service registry, so its operations
now return `501`; its compat tests and probe data are deleted.

Service counts drop accordingly: **156 services** (46 native, 110 Moto-backed).
The counts in `README.md` and `CLAUDE.md` were already stale by one and are now
recomputed from the registry rather than hand-maintained.

### Fixed

- **`uv.lock` was unparseable.** An earlier merge left a duplicated `stevedore`
  package block, and `uv` refused to read the file at all (`Dependency 'stevedore'
  has missing 'source' field but has more than one matching package`). Regenerated.
- **Lambda .NET on slim images.** `DOTNET_SYSTEM_GLOBALIZATION_INVARIANT` was set
  at the image level but three code paths in the .NET runtime built their own
  environment without it — the `dotnet --list-runtimes` probe passed no `env=` at
  all. dotnet then needed libicu, whose package name moves between Debian releases,
  and crashed. All dotnet subprocesses now go through one `_dotnet_compile_env()`.
- Upstream fixes to moto for CloudDirectory (missing root object broke every
  `ObjectReference` operation), CloudFront (ten handlers calling a removed
  `response_template()`, plus config accessors the serializer needs), Connect
  (two handlers reading parameters absent from their input shapes), EC2 (five
  handlers reading dict-returning backends as objects) and S3 (the lost Metadata
  Tables stubs, which made `CreateBucketMetadataConfiguration` fall through to the
  browser-upload path).
- **S3 object retention.** `GetObjectRetention` was missing from the object `GET`
  dispatch, so it fell through to `GetObject` and returned the object's bytes —
  callers saw a parse failure surfaced as a 500. Its response also placed
  `Mode`/`RetainUntilDate` at the top level instead of inside `Retention`.
- **S3Control batch jobs.** `UpdateJobPriority` and `UpdateJobStatus` read their
  inputs from the request body, but the model locates both in the querystring, so
  every call applied priority `0` and an empty status.
- **Two endpoints shared by two operations** were always dispatched to the sibling,
  because the query marker that separates them is invisible to the URI matcher:
  `POST /apikeys?mode=import` (ImportApiKeys) and
  `POST /backup-vaults/{name}/mpaApprovalTeam?delete`
  (DisassociateBackupVaultMpaApprovalTeam).
- **Lost state and operations** restored in moto: CloudDirectory's root object,
  NetworkManager's per-network collections (every `CreateConnection` and
  `Associate*` call 500'd), ServiceCatalog's initial provisioning artifact (so
  products had none), `KeyGroup.update()`, LakeFormation's `UpdateDataCellsFilter`
  and `StartQueryPlanning`, and S3's Metadata Tables stubs.
- **Unknown identifiers now raise the modelled error** rather than a 500, across
  RDS (5 lookups), EC2's `ModifyTransitGatewayVpcAttachment`, AutoScaling's
  `DisableMetricsCollection`, KinesisAnalyticsV2's `DescribeApplication` and
  MediaStore's `ListTagsForResource` (which also now resolves an ARN, not just a
  name).

## 2026.8.24

### Added

#### EC2 Capacity Profiles - Deterministic capacity management

Configurable EC2 capacity model for testing launch workflows, spot fallback, and `InsufficientInstanceCapacity` handling.

- New admin endpoints under `/_robotocore/ec2/capacity`:
  - `GET /_robotocore/ec2/capacity` — List capacity profiles
  - `POST /_robotocore/ec2/capacity` — Set capacity profile
  - `DELETE /_robotocore/ec2/capacity` — Delete capacity profile
  - `POST /_robotocore/ec2/capacity/reset` — Reset all capacity profiles
  - `POST /_robotocore/ec2/capacity/chaos` — Set chaos override for capacity
- Capacity model per (instance-type, availability-zone):
  - `total_capacity` — Maximum instances that can be launched
  - `available_capacity` — Current available capacity
  - `spot_available` — Whether spot instances are available
  - `spot_price` — Spot price when available
  - `enabled` — Whether the offering exists (for unsupported errors)
- `RunInstances` now checks capacity and returns proper AWS error codes:
  - `InsufficientInstanceCapacity` (HTTP 500) when capacity exhausted
  - `Unsupported` (HTTP 400) for disabled offerings
- `RequestSpotInstances` with deterministic spot fulfillment:
  - Returns `capacity-not-available` status when spot unavailable
  - Returns `fulfilled` status with instance ID when spot available
- Chaos integration: Capacity rules can be overridden via chaos endpoint
- State snapshot integration: Capacity profiles round-trip with save/load

- **EC2 Fast Snapshot Restore (FSR) support**: Implemented `EnableFastSnapshotRestores`,
  `DisableFastSnapshotRestores`, and `DescribeFastSnapshotRestores` operations with
  proper state machine modeling (`enabling` → `optimizing` → `enabled`; `disabling` → `disabled`).
  FSR state is tracked per (snapshot-id, availability-zone) pair.
- **VolumeInitializationRate support**: `CreateVolume` now accepts `VolumeInitializationRate`
  parameter when creating volumes from snapshots, with validation (100-300 range) and
  proper error responses.
- **Volume hydration state modeling**: Volumes created from snapshots now track a
  deterministic hydration profile — `cold` (lazy-loaded), `initialized` (fully hydrated),
  or `fsr-backed` (instant-ready via FSR). This state is exposed via the provider's
  `get_volume_hydration_state()` function for testing/inspection.
- **Chaos and audit integration**: FSR state transitions and CreateVolume operations
  are wired through the existing chaos-engineering (`POST /_robotocore/chaos/rules`)
  and audit-log (`GET /_robotocore/audit`) interfaces.

- **ECR OCI Registry v2 data plane** — Docker/ECR-compatible registry endpoints for pushing and pulling container images:
  - `GET /v2/` — Registry availability check
  - `GET/PUT/DELETE /v2/{name}/manifests/{reference}` — Manifest operations by tag or digest
  - `GET/HEAD /v2/{name}/blobs/{digest}` — Blob (layer) operations
  - `POST/PATCH/PUT/DELETE /v2/{name}/blobs/uploads/{uuid}` — Blob upload session flow
  - `GET /v2/{name}/tags/list` — List all tags in a repository
  - Bearer token and Basic auth support compatible with ECR's `GetAuthorizationToken` credential
  - Image tag immutability enforcement (`imageTagMutability=IMMUTABLE`)
  - Full integration with existing ECR control plane — images pushed via `/v2/` are visible to `BatchGetImage`, `ListImages`, etc.

#### EC2 Guest Executor - Pluggable user-data execution

New opt-in feature that executes EC2 instance user-data (cloud-init scripts) inside real containers. When enabled via `ROBOTOCORE_EC2_GUEST_EXECUTOR=1`, `RunInstances` launches a guest container for each instance and executes the user-data payload, capturing stdout/stderr/exit-code for each command.

**Features:**
- **User-data parsing**: Supports plain shell scripts (`#!`), MIME multi-part messages (cloud-init format), and base64-encoded data
- **Container execution**: Spins up containers using a configurable image (default: `jrei/systemd-ubuntu:22.04`) to execute user-data
- **Block device support**: Instance `BlockDeviceMappings` are exposed as volumes inside the guest container
- **IMDS support**: Instance metadata service endpoints available inside the guest (instance-id, instance-type, IAM credentials)
- **Systemd compatibility**: Guest containers run systemd for service management (`systemctl start/enable`)
- **Execution evidence**: Structured capture of stdout/stderr/exit-code per command, retrievable via `/_robotocore/ec2/guest/executions/{instance_id}`

**Configuration:**
- `ROBOTOCORE_EC2_GUEST_EXECUTOR=1` - Enable guest execution (default: disabled)
- `ROBOTOCORE_EC2_GUEST_IMAGE` - Container image for guests (default: `jrei/systemd-ubuntu:22.04`)

**API Endpoints:**
- `GET /_robotocore/ec2/guest/executions` - List all executions
- `GET /_robotocore/ec2/guest/executions/{instance_id}` - Get execution details for an instance

**Design:**
- Zero overhead when disabled - default EC2 behavior unchanged
- Guest execution is opt-in per environment
- Containers are torn down when instances are terminated
- Thread-safe execution tracking

#### Packer-compatible virtual instance transport

New opt-in container-backed EC2 instance transport for Packer's `amazon-ebs` builder.

- SSH and SSM transport support for provisioner connectivity
- File upload with proper destination path semantics (file vs directory validation)
- Shell provisioner execution with environment variables and working directory
- AMI creation with identity clearing (machine-id, hostname, SSH host keys)
- Filesystem state persistence to `/opt/ami-state` for AMI contents
- Fresh identity for instances launched from AMIs
- Enable with `ROBOTOCORE_PACKER_TRANSPORT=1` environment variable

## 2026.5.13 (2026-05-13)

### Breaking: Docker Hub image renamed to `jackdanger/robotocore`

The `robotocore/robotocore` organisation on Docker Hub costs $15/month
for a new org; we've moved Docker Hub publishing to the personal
namespace `jackdanger/robotocore` instead. **All Docker Hub image
references must update.** The GHCR image at
`ghcr.io/robotocore/robotocore:*` is **unchanged** and remains the
canonical pull location for users who prefer GitHub Container Registry.

```diff
- docker run -p 4566:4566 robotocore/robotocore:latest
+ docker run -p 4566:4566 jackdanger/robotocore:latest

# GHCR alternative (unchanged):
  docker run -p 4566:4566 ghcr.io/robotocore/robotocore:latest
```

Migrated references include the release workflow, all README/AGENTS/
LOCALSTACK docs, every per-service README, the docker extension,
``robotocore.cli.DEFAULT_IMAGE``, and the in-test skill docs.

### Major: real per-version dispatch for every Lambda runtime

Robotocore previously ran every Lambda function on whatever single
interpreter was baked into the image — a `python3.10` Lambda would
silently execute under the host's Python 3.12. This release ships
**faithful per-version execution** for all five multi-version Lambda
runtime families: every Lambda runtime identifier AWS supports now
either runs on the matching binary in the image, or installs the
matching binary on first invocation.

Supported Lambda runtime IDs and dispatch source:

| Family   | Runtimes | Default (baked) | Fault-in source                    |
| -------- | -------- | --------------- | ---------------------------------- |
| Node.js  | `nodejs18.x`, `nodejs20.x`, `nodejs22.x` | Node 20 | nodejs.org official tarballs |
| Python   | `python3.8`–`python3.13` | host Python 3.12 (in-process) | astral-sh/python-build-standalone |
| Java     | `java8`, `java8.al2`, `java11`, `java17`, `java21` | Temurin JDK 21 | Adoptium API |
| .NET     | `dotnet6`, `dotnet8`, `dotnet9` | SDK 9.0 | Microsoft's `dotnet-install.sh` |
| Ruby     | `ruby3.2`, `ruby3.3`, `ruby3.4` | Ruby 3.4 | Docker Registry pull from `ruby:X-slim` |
| Custom   | `provided.al2`, `provided.al2023` | n/a (user's bootstrap) | n/a |

#### Added

- **Per-runtime executor caching** — `get_executor_for_runtime("ruby3.3")`
  and `get_executor_for_runtime("ruby3.4")` now return distinct cached
  instances threaded with the requested runtime ID. Same for Node.js,
  Java, .NET, Python. (`custom` still shares one instance — there's no
  per-version concept for `provided.*`.)
- **Versioned binary resolution** in `_resolve_binary()` across
  Node/Ruby/Java with per-family `_RUNTIME_BINARY` maps. The .NET
  executor uses `_detect_tfm(runtime)` to pick the matching target
  framework moniker; Python's `PythonExecutor` adds a subprocess
  dispatch path for runtimes that differ from the host Python.
- **Fault-in install framework** (`src/robotocore/services/lambda_/runtimes/install.py`):
  - `InstallPlan` dataclass + per-language plan modules
    (`install_{java,node,python,dotnet,ruby}.py`).
  - `ensure_installed(runtime)` — idempotent, `flock`-protected against
    concurrent installs, blocks the triggering invocation, logs
    progress.
  - Stdlib-only Docker Registry HTTP client for Ruby's source layer pull
    (no `docker` daemon or `skopeo` dependency).
- **New endpoints**:
  - `GET /_robotocore/runtimes` adds per-runtime `status`
    (`installed` | `available_to_install` | `unavailable`) and a
    `faultin_disabled` flag.
  - `POST /_robotocore/runtimes/install` `{"runtimes": [...]}` — pre-warm
    one or more runtimes synchronously. Useful in CI setup so the first
    real Lambda invocation doesn't pay the download cost.
- **Config env vars**:
  - `ROBOTOCORE_RUNTIME_CACHE_DIR` (default: `/var/lib/robotocore/runtimes`)
  - `ROBOTOCORE_RUNTIME_BIN_DIR` (default: `/var/lib/robotocore/bin`,
    prepended to `$PATH` in the image)
  - `ROBOTOCORE_RUNTIME_DOWNLOAD_TIMEOUT` seconds (default: 300)
  - `ROBOTOCORE_RUNTIME_FAULTIN=disabled` to opt out (air-gapped CI).
- **Honest reporting**: `versions[family]` in `/_robotocore/runtimes`
  means "robotocore can faithfully execute this Lambda runtime" — not
  "this binary is installed somewhere". Faulted-in runtimes appear
  after install completes.
- **Divergence warnings**: when a requested runtime resolves to a
  different binary (default, or fault-in install failed), the executor
  logs a warning naming both the requested and actual runtime so
  version mismatch is never silent.

#### Changed

- **Docker images are smaller than pre-feature `main`** despite
  shipping true per-version dispatch:
  - `robotocore:latest` (standard): **722 MB → 463 MB**
  - `robotocore:java-and-dotnet`: **1,578 MB → 1,320 MB**
- The standard image is now well under the CI 500 MB target line that
  had been warning for months.
- `_detect_tfm()` in the .NET executor now picks the TFM matching the
  requested runtime when its SDK is installed, falling back to host max
  (with a warning) when missing. Module-level caches are invalidated
  after fault-in installs so newly-installed SDKs are immediately
  visible.
- The runtimes endpoint no longer advertises versions whose execution
  would silently downgrade — what's reported as `installed` is exactly
  what can be executed faithfully.

#### Fixed

- `Bootstrap.java` is now compiled with `--release 8` so the cached
  `Bootstrap.class` loads on any JVM major from 8 onward — fixes
  `ClassFormatError` that would have broken faulted-in `java8`/`java11`/`java17`
  JREs against the bytecode produced by the baked JDK 21 compiler.
- Unified `DOTNET_ROOT` so the baked SDK 9.0 and faulted-in
  6.0/8.0 SDKs all live under one dotnet host root — fixes the
  cross-root invisibility that would have made faulted-in SDKs
  unusable by the existing `/usr/local/bin/dotnet`.
- Fault-in tar extraction preserves the execute bit on binaries
  (was using `set_attrs=False` which stripped it — first invocation
  of any faulted-in runtime would have exited with `Permission denied`).

#### Migration

No breaking changes. Existing Lambda functions that worked before keep
working: the executor falls back to the host's default binary with a
warning if the requested runtime can't be installed. Behaviour change
to watch:

- Functions that *relied* on the previous silent version mismatch
  (e.g. a `python3.10` function that quietly ran on 3.12) will now
  install Python 3.10 on first invocation and execute under it. Any
  3.10-vs-3.12 stdlib or syntax differences will surface.
- Air-gapped environments: set `ROBOTOCORE_RUNTIME_FAULTIN=disabled`
  and pre-warm needed runtimes via `POST /_robotocore/runtimes/install`
  during image build (or stay on baked defaults).

## 1.0.0 (2026-03-07)

### Overview

First GA release. Robotocore is an MIT-licensed, open-source AWS emulator built on Moto with drop-in LocalStack compatibility. Single Docker container, runs on ARM Mac, no registration, no telemetry.

### Service Coverage

- **147 registered services** (38 native + 109 Moto-backed)
- **158 services with automated compat tests** (100% of the fleet-gated surface)
- **94/94 smoke tests passing**
- **5195+ total tests** (2520 unit + 2675 compat + 42 integration), 0 failures

### Native Providers (38)

Full behavioral fidelity with real execution semantics:

acm, apigateway, apigatewayv2, appsync, batch, cloudformation, cloudwatch,
cognito-idp, config, dynamodb, dynamodbstreams, ec2, ecr, ecs, es, events,
firehose, iam, kinesis, lambda, logs, opensearch, rekognition, resource-groups,
resourcegroupstaggingapi, route53, s3, scheduler, secretsmanager, ses, sesv2,
sns, sqs, ssm, stepfunctions, sts, support, xray

### Moto-backed Services (109)

Routing and request handling via Moto backends with protocol translation:

account, acmpca, amp, apigatewaymanagementapi, applicationautoscaling,
appmesh, athena, autoscaling, backup, bedrock, bedrockagent, budgets, ce,
clouddirectory, cloudfront, cloudhsmv2, cloudtrail, codebuild, codecommit,
codedeploy, codepipeline, cognitoidentity, comprehend, connect,
connectcampaigns, databrew, datapipeline, datasync, dax, dms, ds, dsql,
ec2instanceconnect, efs, eks, elasticache, elasticbeanstalk, elb, elbv2, emr,
emrcontainers, emrserverless, fsx, glacier, glue, greengrass, guardduty,
identitystore, inspector2, iot, iotdata, ivs, kafka, kinesisanalyticsv2,
kinesisvideo, kms, lakeformation, lexv2models, macie2, managedblockchain,
mediaconnect, medialive, mediapackage, mediapackagev2, mediastore, memorydb,
mq, networkfirewall, networkmanager, opensearchserverless, organizations, osis,
panorama, pinpoint, pipes, polly, quicksight, ram, rds, rdsdata, redshift,
redshiftdata, resiliencehub, route53domains, route53resolver, s3control,
s3tables, s3vectors, sagemaker, securityhub, servicecatalog,
servicecatalogappregistry, servicediscovery, ses, shield, signer, ssoadmin,
swf, synthetics, textract, timestreaminfluxdb, timestreamquery, timestreamwrite,
transcribe, transfer, vpclattice, wafv2, workspaces, workspacesweb

### Infrastructure Features

- **Gateway**: Single port (4566), full AWS protocol support (query, json, rest-json, rest-xml, ec2)
- **Chaos Engineering**: Inject ThrottlingException, latency, and custom faults via `/_robotocore/chaos/rules`
- **Resource Browser**: Cross-service resource overview via `/_robotocore/resources`
- **Audit Log**: Ring buffer of recent API calls via `/_robotocore/audit`
- **State Snapshots**: Named save/load with selective persistence via `/_robotocore/state/*`
- **IAM Enforcement**: Opt-in full policy evaluation engine via `ENFORCE_IAM=1`
- **Extensions**: Plugin system with entry point, env var, and directory discovery
- **Observability**: Structured JSON logging, tracing middleware, metrics, init hooks
- **Docker**: Multi-arch image (amd64/arm64), boots in <5s

### Migrating from LocalStack

```bash
# Before (LocalStack)
docker run -p 4566:4566 localstack/localstack

# After (Robotocore)
docker run -p 4566:4566 robotocore

# No code changes needed — same port, same endpoint URL, same AWS CLI flags
aws --endpoint-url=http://localhost:4566 s3 ls
```

### Known Limitations

The following services are NOT registered (Moto backends exist but all operations fail):
directconnect, ebs, forecast, personalize, sdb, servicequotas,
meteringmarketplace, sagemakermetrics, sagemakerruntime,
kinesisvideoarchivedmedia, mediastoredata

These may be added in future releases as Moto adds support.
