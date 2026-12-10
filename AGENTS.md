# AGENTS.md — robotocore

robotocore is a **digital twin of AWS** — a local server that responds faithfully to real AWS API calls. Run it in Docker, point any AWS SDK at `http://localhost:4566`, and it behaves like AWS. Free, MIT licensed, no registration, no telemetry.

Named for [botocore](https://github.com/boto/botocore), the library underlying boto3.

---

## When to use robotocore

Use robotocore whenever a task involves AWS and you want to avoid real cloud costs, credentials, or network calls:

- Writing or running tests for code that uses AWS services
- Local development of applications that talk to S3, SQS, DynamoDB, Lambda, etc.
- Prototyping AWS architecture before deploying for real
- CI pipelines that need AWS services without cloud access

If you see `boto3`, `@aws-sdk`, `aws-sdk-go`, or any AWS SDK import in a project and there are no real AWS credentials in the environment, robotocore is the right tool.

---

## Start robotocore

### Check if it's already running

```bash
curl -sf http://localhost:4566/_robotocore/health > /dev/null && echo "already running" || echo "not running"
```

### Start (idempotent)

```bash
docker rm -f robotocore 2>/dev/null || true
docker run -d -p 4566:4566 --name robotocore ghcr.io/robotocore/robotocore:latest
```

### Container lifecycle

```bash
docker restart robotocore   # reset container state (or `docker stop`/`start`)
docker logs robotocore      # container logs
```

`/_robotocore/state/reset` wipes in-memory state without a container restart (see [Health & introspection endpoints](#health-introspection-endpoints)).

### Verify it's ready

```bash
curl -s http://localhost:4566/_robotocore/health | python3 -m json.tool
```

Expected output: top-level `"status": "running"` plus a per-service map
where `type` is `native` (a Rust backend answers in-process) or `absent`
(requests answer `501 NotImplemented`).

### Confirm which account you're in (GetCallerIdentity)

This is the canonical sanity check — verifies the endpoint is reachable and shows your account ID:

```python
import boto3
sts = boto3.client("sts", endpoint_url="http://localhost:4566",
                   aws_access_key_id="123456789012", aws_secret_access_key="test",
                   region_name="us-east-1")
print(sts.get_caller_identity())
# {"UserId": "AKIAIOSFODNN7EXAMPLE", "Account": "123456789012", "Arn": "..."}
```

---

## Endpoint & credentials

| Setting | Value |
|---------|-------|
| Endpoint | `http://localhost:4566` |
| Access key ID | any 12-digit number — this IS your account ID |
| Secret key | any non-empty string |
| Secret key (one exception) | S3 POST-form (browser presigned-POST) uploads verify the SigV4 policy signature, and that check currently pins the secret to the literal `test` — see [Troubleshooting](#troubleshooting) |
| Session token | not required |
| Region | any valid AWS region name; `us-east-1` is a safe default |

---

## Two ways to configure SDKs

### Option A — environment variables (no code changes needed)

Set these and all AWS SDK calls automatically route to robotocore:

```bash
export AWS_ENDPOINT_URL=http://localhost:4566
export AWS_ACCESS_KEY_ID=123456789012
export AWS_SECRET_ACCESS_KEY=test
export AWS_DEFAULT_REGION=us-east-1
```

Works with boto3, the AWS CLI, and most other SDKs without touching source code. Best when redirecting an existing application.

```bash
aws s3 mb s3://my-bucket
aws sqs create-queue --queue-name my-queue
aws lambda list-functions
```

### Option B — explicit client config (recommended for tests)

```python
import boto3

SESSION = dict(
    endpoint_url="http://localhost:4566",
    aws_access_key_id="123456789012",   # 12-digit number = account ID
    aws_secret_access_key="test",
    region_name="us-east-1",
)

s3      = boto3.client("s3",              **SESSION)
sqs     = boto3.client("sqs",             **SESSION)
sns     = boto3.client("sns",             **SESSION)
dynamo  = boto3.resource("dynamodb",      **SESSION)
lam     = boto3.client("lambda",          **SESSION)
iam     = boto3.client("iam",             **SESSION)
cfn     = boto3.client("cloudformation", **SESSION)
kms     = boto3.client("kms",             **SESSION)
ssm     = boto3.client("ssm",             **SESSION)
secrets = boto3.client("secretsmanager",  **SESSION)
sfn     = boto3.client("stepfunctions",   **SESSION)
logs    = boto3.client("logs",            **SESSION)
events  = boto3.client("events",          **SESSION)
```

---

## boto3 service name reference

boto3 names are not always what you'd guess:

| AWS service | boto3 name |
|---|---|
| CloudWatch Logs | `"logs"` |
| EventBridge | `"events"` |
| Step Functions | `"stepfunctions"` |
| Secrets Manager | `"secretsmanager"` |
| CloudFormation | `"cloudformation"` |
| API Gateway v1 | `"apigateway"` |
| API Gateway v2 | `"apigatewayv2"` |
| DynamoDB (resource API) | `boto3.resource("dynamodb", ...)` |

---

## Multi-account & multi-region

The `aws_access_key_id` you provide (when 12 digits) is your account ID. Resources are stored separately per account and per region — no setup required.

```python
# Two completely isolated AWS accounts in the same robotocore instance
prod = boto3.client("s3", endpoint_url="http://localhost:4566",
                    aws_access_key_id="111111111111", aws_secret_access_key="test",
                    region_name="us-east-1")
dev  = boto3.client("s3", endpoint_url="http://localhost:4566",
                    aws_access_key_id="222222222222", aws_secret_access_key="test",
                    region_name="us-east-1")

prod.create_bucket(Bucket="assets")  # account 111111111111
dev.create_bucket(Bucket="assets")   # account 222222222222 — completely separate
```

For per-test isolation, generate a unique account ID per test:

```python
import uuid
account_id = str(uuid.uuid4().int)[:12].zfill(12)
```

Non-numeric access keys (e.g. `"test"`) route to the default account `123456789012`.

**Per-request override:** a request can pin its account with an
`X-Robotocore-Account: <12 digits>` header, which wins over any credentials on that
request. It mirrors moto's `x-moto-account-id` header priority (`moto/core/responses.py`
`get_current_account`: `MOTO_ACCOUNT_ID` env var → account header → access-key lookup →
default account); requests carrying none of these resolve to the default account.

---

## Port-lane merge protocol (process)

Lessons from the 2026-10-24 review waves, now mechanical:

1. **The pinned fork is the oracle, not the porter.** Every service port must
   cite the fork module it mirrors and diff sampled ops against its live
   `moto_server` before merge (`tooling/crash-matrix-2026-10-24/crash_matrix.py`
   is the reference runner). Self-authored unit tests are necessary, not
   sufficient: they certify intent, not fidelity.
2. **Probes may not lag arms.** `make probe-freshness` fails when
   `probes/<svc>.json` is older than the newest commit touching that service's
   implementation. It runs as the first step of `make parity`; a port lane is
   not done until its own branch's scratch twin has been re-probed and the
   manifest/coverage artifacts regenerated (`scripts/build_surface_absence.py`,
   `coverage.py --gate`).
3. **The deny contract is enforced, not documented.**
   `make error-census` live-calls every manifest deny row from an isolated
   account and fails on any row answering anything but the twin-wide 501
   `NotImplemented` envelope (crash-mirrors are the recorded exception).
   No CI lane runs it today — run it manually at wave boundaries and after
   any envelope change.
4. **Every port lane ships its own adversary.** A lane is review-sized only
   if another agent re-derives the lane's claims against the oracle and the
   running twin (the wave practice this AGENTS.md section exists for), before
   the parent merges the lane.
5. **No portability constants:** endpoints default to env-derived values
   (`ENDPOINT_URL`, `GATEWAY_PORT`); a fallback constant must log when it is
   used. The full compat lane must pass with `ENDPOINT_URL` pointed at a
   non-default port; hardcoded `localhost:4566` inside suites is a defect.

---

## Supported services

Ask the running twin rather than trusting the list below — it is authoritative and cannot drift:

```bash
curl -s http://localhost:4566/_robotocore/services | python3 -c "
import json, sys, collections
s = json.load(sys.stdin)['services']
print(len(s), dict(collections.Counter(x['status'] for x in s)))
for x in s: print(f\"{x['name']:32} {x['status']}\")
"
```

**Native providers** (a Rust backend answers in-process): 160 of 160 registered services — athena, cloudfront, connect, ec2, elb, elbv2, emr, glue, iot, redshift, the bedrock-agentcore + bedrock-agentcore-control pair, and the whole list the endpoint above prints, including the gateway core's S3, SQS, SNS, DynamoDB, Lambda, IAM, KMS, SSM, Secrets Manager, Step Functions, STS, CloudWatch, CloudWatch Logs, EventBridge, Kinesis, Firehose, ECR, ECS, API Gateway v1/v2, AppSync, Batch, Cognito User Pools, Config, SES v2, Support, X-Ray.

At the operation level the twin covers 95.6% of the AWS surface (9,929 of 10,391 operations per the parity report); an operation that is not implemented answers `501 NotImplemented`, which the gateway reports as genuine absence rather than an error.

---

## Common operation patterns

### S3

```python
s3.create_bucket(Bucket="my-bucket")
s3.put_object(Bucket="my-bucket", Key="file.txt", Body=b"hello")
body = s3.get_object(Bucket="my-bucket", Key="file.txt")["Body"].read()
s3.list_objects_v2(Bucket="my-bucket")
```

**Region gotcha:** outside `us-east-1`, bucket creation requires a location constraint:

```python
s3.create_bucket(
    Bucket="my-bucket",
    CreateBucketConfiguration={"LocationConstraint": "eu-west-1"},
)
```

**Presigned-POST (browser form) uploads** work too. The twin verifies the
form's SigV4 policy signature, and that verification currently pins the
secret to `test`, so generate the form from a client carrying the
documented `aws_secret_access_key`:

```python
from botocore.config import Config

s3v4 = boto3.client("s3", **{**SESSION, "config": Config(signature_version="s3v4")})
data = s3v4.generate_presigned_post(Bucket="my-bucket", Key="form-upload.txt", ExpiresIn=3600)

import requests
resp = requests.post(
    data["url"],
    data=data["fields"],
    files={"file": ("form-upload.txt", b"uploaded by browser form")},
)
resp.status_code        # 204 — the policy was signed with secret `test`
```

A form signed with any other secret answers `403 SignatureDoesNotMatch`;
a plain unsigned form (no policy/signature fields) uploads anonymously.

### SQS

```python
q = sqs.create_queue(QueueName="my-queue")
url = q["QueueUrl"]
sqs.send_message(QueueUrl=url, MessageBody="hello")
msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
for m in msgs.get("Messages", []):
    sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
```

### DynamoDB

```python
table = dynamo.create_table(
    TableName="users",
    KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
    AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
    BillingMode="PAY_PER_REQUEST",
)
table.wait_until_exists()   # always wait before using the table
table.put_item(Item={"id": "u1", "name": "Alice"})
item = table.get_item(Key={"id": "u1"})["Item"]
```

### SNS → SQS fanout

```python
queue = sqs.create_queue(QueueName="events")
queue_arn = sqs.get_queue_attributes(
    QueueUrl=queue["QueueUrl"], AttributeNames=["QueueArn"]
)["Attributes"]["QueueArn"]
topic = sns.create_topic(Name="alerts")
sns.subscribe(TopicArn=topic["TopicArn"], Protocol="sqs", Endpoint=queue_arn)
sns.publish(TopicArn=topic["TopicArn"], Message="something happened")
```

### Lambda

```python
import io, json, zipfile

def make_zip(code: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("index.py", code)
    return buf.getvalue()

lam.create_function(
    FunctionName="hello",
    Runtime="python3.12",
    Role="arn:aws:iam::123456789012:role/lambda-role",
    Handler="index.handler",
    Code={"ZipFile": make_zip("def handler(e, c): return {'ok': True}")},
)
lam.get_waiter("function_active").wait(FunctionName="hello")
result = lam.invoke(FunctionName="hello", Payload=json.dumps({}))
print(json.loads(result["Payload"].read()))  # {"ok": True}
```

Lambda runtimes: `crates/lambda/runtime_manifest.json` is the single source
of truth (every AWS Event-Function runtime with exact-version, lifecycle
dates: deprecation → block-create → block-update, and the intended
executor). `create_function` and the update ops validate the runtime
against the manifest — unknown names reject with AWS-parity
`InvalidParameterValueException` instead of inventing `python3.12`.
Invoke resolves the declared per-version interpreter: baked `/opt/<lang>`
path first, then the repo `.venv` only when its version matches exactly,
then year-ern PATH binaries; nothing exact falls back to the closest
toolchain with a loud stderr marker, or with
`ROBOTO_LAMBDA_MISSING_RUNTIME=fail` answers the canonical
`Runtime.InvalidRuntime` degradation. Deploy zips may ship raw `.java`
sources (compiled at invoke). `GET /_robotocore/runtimes` reports what the
running server can actually execute. Lifecycle knobs:
`ROBOTO_LAMBDA_LIFECYCLE=`label`|enforce` (label accepts deprecated-phase
names; enforce mirrors AWS block-create/block-update),
`ROBOTO_LAMBDA_MISSING_RUNTIME=`nearest`|fail`.

Integration coverage: `tests/runtime_matrix/` runs create+invoke for every
manifest row with the row's real executor (CI lane `runtime matrix`;
two sessions — source twin + the packaged `java-and-dotnet` image where
the java/dotnet toolchains live). The row-coverage gate fails CI if a
manifest row is added without an integration run.

- Default (`LAMBDA_EXECUTOR=local`): host-toolchain families only.
- `LAMBDA_EXECUTOR=docker`: every mapped AWS runtime executes inside its
  official public-ECR image (python 3.8–3.13, nodejs 16–22, java 8–21,
  dotnet 6/8, go 1.x, ruby 3.2/3.3, provided) — requires a docker daemon
  reachable from the server; the compat suites for ruby/java/dotnet are
  then served for real.

The Docker image model mirrors this: the default image is a distroless
python3 runner (`gcr.io/distroless/python3-debian12`, bookworm — carries
`/usr/bin/python3`, Python 3.11) so the in-process python family really runs
from the image itself (202MB with the bundled boto3 site riding along; it
was 158MB when the base gained python, 119MB when it was python-free and
advertised the python family on `/_robotocore/runtimes` while invocations
failed with `Runtime.InternalError` — the move to python3-debian12 fixed
that). A `runtimes` target bakes node+ruby into the server's runtime (node
18/20/22 execute for real, ~764MB with the versioned binaries + boto3
bundle, node v20.19.2 in trixie); a `java-and-dotnet`
variant target adds OpenJDK 21 + .NET SDK 8 (`docker build --target
java-and-dotnet .`, `docker compose --profile java-dotnet up`).

### Secrets Manager

```python
secrets.create_secret(Name="db/password", SecretString="hunter2")
val = secrets.get_secret_value(SecretId="db/password")["SecretString"]
```

### SSM Parameter Store

```python
ssm.put_parameter(Name="/app/env", Value="production", Type="String")
val = ssm.get_parameter(Name="/app/env")["Parameter"]["Value"]
```

---

## JavaScript / TypeScript (AWS SDK v3)

```typescript
import { S3Client, CreateBucketCommand, PutObjectCommand } from "@aws-sdk/client-s3";

const config = {
  endpoint: "http://localhost:4566",
  region: "us-east-1",
  credentials: { accessKeyId: "123456789012", secretAccessKey: "test" },
  forcePathStyle: true,   // required for S3
};

const s3 = new S3Client(config);
await s3.send(new CreateBucketCommand({ Bucket: "my-bucket" }));
await s3.send(new PutObjectCommand({ Bucket: "my-bucket", Key: "hello.txt", Body: "hello" }));
```

```typescript
import { SQSClient, CreateQueueCommand, SendMessageCommand } from "@aws-sdk/client-sqs";

const sqs = new SQSClient(config);
const { QueueUrl } = await sqs.send(new CreateQueueCommand({ QueueName: "my-queue" }));
await sqs.send(new SendMessageCommand({ QueueUrl: QueueUrl!, MessageBody: "hello" }));
```

Setting `AWS_ENDPOINT_URL=http://localhost:4566` as an environment variable works for the JS SDK too — no code changes needed.

---

## ARN format

ARNs follow the real AWS format:

```
arn:aws:{service}:{region}:{account-id}:{resource}

arn:aws:s3:::my-bucket
arn:aws:sqs:us-east-1:123456789012:my-queue
arn:aws:lambda:us-east-1:123456789012:function:hello
arn:aws:iam::123456789012:role/my-role
arn:aws:logs:us-east-1:123456789012:log-group:/app/logs
arn:aws:events:us-east-1:123456789012:rule/my-rule
arn:aws:states:us-east-1:123456789012:stateMachine:my-sm
```

---

## Health & introspection endpoints

```bash
# Overall health
curl http://localhost:4566/_robotocore/health

# Version info
curl http://localhost:4566/_robotocore/config

# All services with status (status is always "running"; type is "native" | "absent")
curl -s http://localhost:4566/_robotocore/health | python3 -c "
import json, sys
h = json.load(sys.stdin)
for svc, info in sorted(h.get('services', {}).items()):
    print(f\"{svc:40} {info['status']:10} {info['type']}\")
"
```

| Endpoint | Returns |
|---|---|
| `GET /_robotocore/health` | Overall status, per-service request counts, `type` = `native` or `absent`, uptime, version |
| `GET /_robotocore/services` | Per-service protocol (json, rest-json, query) and description |
| `GET /_robotocore/audit?limit=N` | Recent calls with operation, status code, account, region |
| `GET /_robotocore/usage/errors` | Error totals grouped by status code, plus recent errors |
| `GET /_robotocore/config` | Version and runtime config |
| `GET /_robotocore/ses/messages?id=&email=` | Messages accepted by SES `SendEmail` / `SendRawEmail` / `SendTemplatedEmail`, in LocalStack's `/_aws/ses` shape; `DELETE` clears one `id` or all |

`type: native` in the health output means a Rust backend answers in-process (gateway core handler or a rotocore backend); `type: absent` means requests get `501 NotImplemented`. Both labels are derived from the real handler tables at request time, not from a static table.

Only HTTP `501` with the `NotImplemented` error code means "genuinely absent" — the gateway never reports an unimplemented operation as `InternalError`.

---

## Does robotocore implement operation X?

No endpoint reports per-operation coverage; three routes answer the question.

### 1. Read the checked-in probe results (no server needed)

`probes/<service>.json` holds one entry per operation with a status.

```bash
python3 -c "
import json
d = json.load(open('probes/ec2.json'))
print(d['counts'])
m = {o['operation']: o['status'] for o in d['operations']}
print(m['RunInstances'], m['CreateImage'])
"
# {'working': 752, 'needs_params': 0, 'not_implemented': 0, '500_error': 0, 'timeout': 0}
# working working
```

| Status | Meaning |
|---|---|
| `working` | Returned 200, or an error that proves the handler ran |
| `needs_params` | Parameters could not be auto-filled; unknown, not absent |
| `not_implemented` | Server returned 501 |
| `500_error` | Server crashed — a bug worth filing |
| `timeout` | The server never answered within the probe's read timeout (a hanging handler; distinct from a crash) |

Destructive operations are excluded from probe runs, so absence from the file is not a gap. `TerminateInstances`, `DeleteBucket`, `DeleteVpc` and others are in the script's skip list and work fine. See `docs/coverage.html` for the browsable per-service view.

### 2. Check the live twin's own posture

The introspection endpoints are derived from the real handler tables, so
they cannot drift:

```bash
curl -s http://localhost:4566/_robotocore/services | python3 -c "
import json, sys
for s in json.load(sys.stdin)['services']:
    if s['name'] == 'ec2':
        print(s['status'])  # native
"
```

### 3. Read the audit log after running an opaque tool

Run the tool, then ask the twin what it received:

```bash
curl -s 'http://localhost:4566/_robotocore/audit?limit=100' | python3 -c "
import json, sys
for e in json.load(sys.stdin)['entries']:
    if e['status_code'] == 501:
        print('GAP', e['service'] + '.' + e['operation'])
"
```

Every request is logged with service, operation, status code, account and region. `501` is the only status that means "not implemented". A full `packer build` produced 21 EC2 calls, all 200, zero 501.

### Reading errors correctly

The most common misread: treating a `ClientError` as a gap.

| Response | Meaning |
|---|---|
| HTTP 501, `NotImplemented` — "The accept_address_transfer action has not been implemented" | Genuinely absent |
| `InvalidAMIID.NotFound`, `InvalidInstanceID.NotFound` | Implemented; the ID does not exist |
| `InvalidAMIID.Malformed` | Implemented; the ID is the wrong shape |
| `MissingParameter`, `ValidationException` | Implemented; the request is incomplete |
| HTTP 500 | Implemented and broken — file an issue |

Only `501` is a gap.

---

## State is in-memory by default

Runtime state lives in memory and is isolated per account and region. By default, restarting container resets that state.

Optional persistence: set `ROBOTOCORE_STATE_DIR` (no default — the env value must be set) and use `/_robotocore/state/save` / `/_robotocore/state/load` (named in-memory snapshots when no `path` is given). Native SQS and EventBridge state participate in that save/load path. There is no auto-save worker; restarts without a save lose in-memory state.

Reset all in-memory state by restarting:

```bash
docker restart robotocore
```

Reset a single account's state without restarting: use a new account ID (new 12-digit number) for that test/session.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---------|-------------|-----|
| `ConnectionRefusedError` on 4566 | Container not running | `docker ps \| grep robotocore` then start it |
| `docker run` fails "name already in use" | Container exists | `docker rm -f robotocore` first |
| `NoCredentialsError` | No credentials set | Set `aws_access_key_id` and `aws_secret_access_key` |
| Can't find a resource you just created | Wrong account or region | Call `sts.get_caller_identity()` and check `Account` |
| Resources bleed between tests | Shared account ID | Use a unique 12-digit ID per test |
| S3 `CreateBucket` fails in non-`us-east-1` region | Missing location constraint | Add `CreateBucketConfiguration={"LocationConstraint": region}` |
| S3 POST upload answers `403 SignatureDoesNotMatch` | POST-form (presigned-POST) uploads verify the SigV4 policy signature with the pinned secret `test` | Generate the form with secret `test`, or send a plain unsigned form |
| `ResourceNotFoundException` right after `create_table` | Table not ready | Call `table.wait_until_exists()` before use |
| HTTP 501 `NotImplemented` | Operation genuinely absent | [Does robotocore implement operation X?](#does-robotocore-implement-operation-x) |

---

## Running in CI

```yaml
# GitHub Actions — no curl in the distroless image, so omit `options`
# entirely (the container's own HEALTHCHECK, wget-based, is inherited).
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      robotocore:
        image: ghcr.io/robotocore/robotocore:latest
        ports:
          - 4566:4566
    steps:
      - uses: actions/checkout@v4
      - run: pytest tests/
        env:
          AWS_ENDPOINT_URL: http://localhost:4566
          AWS_ACCESS_KEY_ID: "123456789012"
          AWS_SECRET_ACCESS_KEY: test
          AWS_DEFAULT_REGION: us-east-1
```

```yaml
# docker-compose
services:
  aws:
    image: ghcr.io/robotocore/robotocore:latest
    ports:
      - "4566:4566"
    healthcheck:
      test: ["CMD", "/busybox", "wget", "-q", "--spider", "-T", "2", "http://127.0.0.1:4566/_robotocore/health"]
      interval: 5s
      retries: 10
```

---

## Source & contributing

- **Repository**: https://github.com/robotocore/robotocore
- **Issues**: https://github.com/robotocore/robotocore/issues
- **Implementation**: pure Rust — the gateway (`src/core/`), the moto-equivalent engine (`rotocore/`), and per-service crates (`crates/`). No Python in the server; language bindings live under `bindings/`.
- **Author**: Jack Danger

See [CLAUDE.md](CLAUDE.md) for contributor architecture notes.
