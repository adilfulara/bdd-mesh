# bdd-mesh

BDD smoke tests for a zero-trust Istio mesh. The tests use Gherkin and godog.

The lab proves one rule. An approved client gets 200 from the server. An unapproved client gets 403.
The framework tests the data plane: workloads call each other and get a response. The
control plane is under test, not part of the framework. The lab uses a small demo stand-in
for it. Each scenario deploys its own pods in its own namespaces. The scenarios run in parallel.
For hand-run results, read `doc/observations.md`.

This README has three guides, then the reference:

- [Write a test](#write-a-test): for people who write `.feature` files. No Go is necessary.
- [Write a test in Go](#write-a-test-in-go): the same test as plain Go code, with no Gherkin.
- [Add a sentence](#add-a-sentence): for developers who add new Gherkin sentences.

## Write a test

A test is a `.feature` file in `test/bdd/features/`. It uses sentences that already exist.
You tell which apps exist, what the mesh allows, and which responses you expect. The framework
deploys the apps, waits, checks, and removes everything at the end.

```gherkin
@smoke
Feature: Only the approved client can call a server

  Scenario: Only the approved client can call echo
    Given the workloads:
      | name       | role | namespace |
      | echo       | echo | ns-server |
      | curl       | curl | ns-client |
      | curl-other | curl | ns-client |
    And "curl" is approved to call "echo"
    Then the responses are eventually:
      | from       | to   | path | status |
      | curl       | echo | /    | 200    |
      | curl-other | echo | /    | 403    |
```

Read it from top to bottom. Deploy three apps. Allow one call. Expect 200 for the approved
client and 403 for the other client. Put one scenario in each file.

### Sentences you can use

| Sentence | What it does |
|---|---|
| `Given the workloads:` | Deploys one app for each row. Columns: `name`, `namespace`, and `role` (`echo` or `curl`) or `image` (any image). Optional: `cluster`, `replicas`, `port` (`<service>:<target>`), `serviceAccount`, `revision` (the Istio control plane of the namespace). |
| `Given "A" is approved to call "B"` | Lets app A call app B. Lab clusters only. |
| `Given "B" is exposed at "host"` | Puts app B behind the ingress gateway at that host. Lab clusters only. |
| `When the object is created:` | Creates any Kubernetes object from the YAML under the sentence. |
| `Then the responses are eventually:` | Calls between apps. Columns: `from`, `to`, `path`, `status`. Use `000` for no response. |
| `Then the gateway responses are eventually:` | Calls through the gateway. Columns: `host`, `path`, `status`. |
| `Then the objects eventually match:` | Reads objects and tests them with a jq expression. |
| `Then the objects eventually do not exist:` | Waits until the objects are gone. |

Each scenario gets its own namespaces with a random suffix, so scenarios run side by side.
`Then` sentences try again until they pass or their time limit ends.
Values that change per environment are [variables](#variables).
For the object sentences, read
[Creating and checking Kubernetes objects](#creating-and-checking-kubernetes-objects).

### Run it

```zsh
make cluster-up istio-install baseline-apply gateway-install   # once, on kind
make bdd                                                        # all features
make bdd FEATURE=features/no-route.feature                     # one feature
make cluster-down                                               # when you are done
```

For more options, read [Run](#run).

### When a test fails

The run prints one line for each piece of work and each check. Each line shows passed,
failed, skipped or stopped, and the time it took. A skipped line names the failure that
caused it. The last line is the command that runs the failed feature again. For an example,
read [Reports](#reports).

To keep what a failed scenario created, so that you can examine it:

```zsh
BDD_KEEP_ON_FAIL=1 make bdd FEATURE=features/no-route.feature
```

## Write a test in Go

You can write a scenario as a normal Go test, with no Gherkin. This is
`test/example/approved_client_test.go`. It deploys go-httpbin as the server and curl as the
client, approves the connection, and expects 200:

```go
// Images pinned in versions.env.
const (
	httpbinImage = "docker.io/mccutchen/go-httpbin:v2.15.0"
	curlImage    = "docker.io/curlimages/curl:8.16.0"
)

func TestApprovedClientGets200(t *testing.T) {
	ctx := context.Background()

	clusters, err := mesh.LoadClusters("../../clusters.yaml")
	if err != nil {
		t.Fatal(err)
	}
	sc := mesh.NewScenario(ctx, clusters, mesh.Options{})
	t.Cleanup(func() {
		// Delete everything the scenario created, newest first.
		if err := sc.Teardown(ctx); err != nil {
			t.Error(err)
		}
		if t.Failed() {
			t.Errorf("report:\n%s", sc.Report())
		}
	})

	// The server: go-httpbin listens on 8080, behind a Service on port 8000.
	server := mesh.NewWorkload("httpbin", httpbinImage).Port(8000, 8080).In("ns-server")
	// The client: curl, kept running so that checks can exec curl in it.
	client := mesh.NewWorkload("curl", curlImage).Command("/bin/sleep", "infinity").In("ns-client")
	for _, w := range []mesh.Workload{server, client} {
		if _, err := mesh.Deploy(sc, w); err != nil {
			t.Fatal(err)
		}
	}

	// Approve the connection from the client to the server.
	if err := controlplane.Approve(sc, "curl", "httpbin"); err != nil {
		t.Fatal(err)
	}

	// Wait for setup, then expect 200 for a request from the client to the server.
	if err := sc.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mesh.Check(ctx, sc, mesh.From(client).GET(server, "/get").Expect(200)); err != nil {
		t.Fatal(err)
	}
}
```

A test in Go has four parts:

1. **Make a scenario.** `mesh.NewScenario` gives each scenario its own namespaces. `sc.Teardown`
   in `t.Cleanup` runs when the test ends. It undoes everything that the test created, newest
   first. Each create registers its own undo when it succeeds, so a new scenario has nothing to undo.
2. **Set up.** `mesh.Deploy` and `controlplane.Approve` start their work in the background and
   return at once. They wait for each other when necessary, so you do not put them in order.
3. **Wait.** `sc.Wait` waits until all setup is done. If setup failed, it returns the first failure.
4. **Check.** `mesh.Check` tries again until it gets the expected status, for up to 2 minutes.
   To run many checks at the same time, give them to `scenario.Parallel`.

A workload can be any image:

- `mesh.NewWorkload(name, image)` makes any image a workload. Add `.Port(service, target)` to
  give it a Service. `.Env(name, value)`, `.Args(...)` and `.Command(...)` set the container
  environment, CMD and entrypoint.
- `mesh.EchoServer(name)` and `mesh.CurlClient(name)` are ready-made presets on `NewWorkload`.
- A client calls other workloads with `curl`, so a client image must have `curl`.
  `CurlClient` has it. When a client has no `curl`, the check stops at once and says so.
- `.Revision(rev)` picks the Istio control plane of the namespace (`istio.io/rev`). See
  [Namespace revision](#namespace-revision).

Variables work in Go too. Set them in `mesh.Options`. `sc.Expand(text)` expands `$name` and
`${namespace:<name>}` in text, and `CheckObject` gives the variables to jq:

```go
sc := mesh.NewScenario(ctx, clusters, mesh.Options{
	Vars: map[string]string{"mesh_rev": "stable"},
})
rev, err := sc.Expand("$mesh_rev")
```

The names must pass `mesh.ValidateVars`. A bad name fails the first `Expand`, `ValidateObject`
or `CheckObject`.

Run the test on a cluster that is ready (see [Run it](#run-it)):

```zsh
go test ./test/example/ -count=1 -v
```

## Add a sentence

Add a sentence when the features need a step that does not exist. A step is a thin wrapper
around the calls in [Write a test in Go](#write-a-test-in-go). Write one Go function in
`test/bdd/steps/`, register its sentence in a `registerXSteps` function, and call that
function from `Initializer` in `test/bdd/steps/steps.go`.

There is one rule:

- A `Given` or `When` step starts work and returns at once, like `mesh.Deploy`.
- A `Then` step calls `msc.Wait(ctx)` first, then runs its checks.

This is the full step for `Given "curl" is approved to call "echo"`, from
`test/bdd/steps/approval.go`:

```go
func registerApprovalSteps(sc *godog.ScenarioContext) {
	sc.Given(`^"([^"]*)" is approved to call "([^"]*)"$`, approve)
}

func approve(ctx context.Context, clientName, serverName string) (context.Context, error) {
	msc := mesh.ScenarioFrom(ctx)
	if err := controlplane.Approve(msc, clientName, serverName); err != nil {
		return ctx, err
	}
	return ctx, nil
}
```

`mesh.ScenarioFrom(ctx)` gives the scenario of the running Gherkin scenario. A hook makes it
before the scenario and tears it down after the scenario. For a `Then` step with a table, read
`test/bdd/steps/responses.go`. It makes one `mesh.Check` for each row and gives them all to
`scenario.Parallel`.

When no mesh action does what your step needs, write a new action. `Deploy` in
`pkg/mesh/workload.go` is the model: it starts its work with `scenario.Go`, waits for the work it
needs with `Result`, and registers its undo with `Cleanup`.

### The tools

| To do this | Use |
|---|---|
| Start work and get its value later | `scenario.Go` |
| Start shared work one time, even when many steps ask for it | `scenario.GoOnce` |
| Get earlier work by its name | `scenario.Find`, or `mesh.Find` for a workload |
| Wait for one piece of work | `task.Result(ctx)` |
| Wait for all setup work | `msc.Wait(ctx)`, only in a `Then` step |
| Try a check again until it passes | `msc.Eventually` with `scenario.Within` and `scenario.Every` |
| Stop a check that can never pass | `return scenario.StopPolling(err)` |
| Run checks at the same time | `scenario.Parallel` |
| Undo something at the end | `msc.Cleanup(name, fn)` |
| Log | `msc.Logger()`. Use Info for what happened and Debug for detail. |

### What the framework does for you

- It runs each `Cleanup` at the end, newest first, also when the test fails.
- When work fails, the work that waits on it is marked skipped. The skip names the first failure.
- A panic becomes a normal failure with its stack.
- When two pieces of work wait on each other, both fail at once. They do not hang.
- It prints one report line for each piece of work, each check and each cleanup.

It also stops these mistakes at once, with a clear error:

- Two pieces of work with the same name.
- `Find` for a name that no earlier step started.
- `msc.Wait` inside background work. Use `task.Result` there.

### Where to add things

- A new sentence: add a step function in `test/bdd/steps/`. It uses `pkg/mesh`, `scenario` and,
  for control-plane actions, `internal/controlplane`. Add a unit test next to it, then run
  `make test` and `make bdd`.
- A new role: add one entry to the `roles` map in `test/bdd/steps/workloads.go`.
- A new workload column: add one entry to the `settings` map in the same file.
- Code that more than one step uses: make it a mesh action in `pkg/mesh/`, in the file of the
  spec type that it takes. `Deploy` in `pkg/mesh/workload.go` is the model.
- A new data-plane spec: add it in `pkg/mesh/` as a value type. Add its actions as free
  functions in the same file using `scenario.Go`, `scenario.Find`, `sc.Eventually` and
  `sc.Cleanup`. Add its builder in `internal/objects/`.
- A new control-plane action: add it in `internal/controlplane/`. It uses only the public API
  of `pkg/mesh` and `scenario`, `internal/kube` and `internal/objects`.
- A new scenario-support feature: add it in `internal/scenario/`. It must not import `pkg/mesh`,
  Kubernetes, Istio or godog. `internal/scenario/boundary_test.go` enforces this.
- A test for a different system: add a domain package beside `pkg/mesh`
  and embed `*scenario.Scenario`.

## How the framework is built

The framework has six parts. Features use steps. Steps use the mesh API, which builds on the
scenario support package, and they use the control-plane stand-in for control-plane actions.

| Layer | Folder | What it holds |
|---|---|---|
| Feature | `test/bdd/features/` | Gherkin scenarios, one scenario per file. Gherkin is the only test language. |
| Step | `test/bdd/steps/` | One Go function for each Gherkin sentence. It starts named work or runs checks. |
| Scenario support | `internal/scenario/` | Support code for one scenario: named background work, checks, cleanup and the report. It imports only the standard library and `internal/scenario/...`. `internal/scenario/internal/retry/` holds the poll loop. |
| Mesh API | `pkg/mesh/` | The mesh domain: clusters, workloads, requests, gateway requests, object specs, the scenario that holds one run's mesh state, and actions (`Deploy`, `EnsureNamespace`, `Find`, `Check`, `CheckGateway`, `ValidateWorkloads`, `CreateObject`, `ValidateObject`, `CheckObject`, `CheckObjectGone`). It builds on `scenario`. |
| Internal | `internal/` | The Kubernetes calls and the object builders. Only this module can import it. |
| Control plane | `internal/controlplane/` | A demo stand-in for the control plane under test: `Approve`, `Expose` and `VerifyBaseline`. The framework does not expose it. Steps and the suite call it. |

### Named work, find, wait

A scenario runs its Gherkin steps in order. Three ideas tie them together:

1. **Named work.** A `Given` or `When` step starts work in the background under a plain name
   (such as `deploy echo` or `approve curl -> echo`) and returns at once.
2. **Find.** A later step looks up earlier work by name with `mesh.Find`. If no earlier step
   started that name, the step fails at once with a clear message. Inside its own background
   work, the step calls `Task.Result(ctx)` to wait for the earlier value. Order always follows
   the data.
3. **Wait.** A `Then` step calls `sc.Wait(ctx)` to wait for every work item started so far,
   then runs its checks in parallel with `scenario.Parallel` and `sc.Eventually`. If setup
   failed, `Wait` returns that failure without running checks.

The steps follow this flow:

```go
// Given the workloads: deploy each row in the background and return at once.
if _, err := mesh.Deploy(sc, w); err != nil {
	return err
}

// And "curl" is approved to call "echo": find both workloads and start approval in the background.
if err := controlplane.Approve(sc, "curl", "echo"); err != nil {
	return err
}

// Then the responses are eventually: wait for setup, then run every check in parallel.
if err := sc.Wait(ctx); err != nil {
	return err
}
return scenario.Parallel(ctx, func(ctx context.Context) error {
	return mesh.Check(ctx, sc, req, scenario.Every(t.CheckEvery), scenario.Within(t.Check))
})
```

| Term | What it is | In Go |
|---|---|---|
| Clusters | The cluster registry, with one client and exec client per cluster. The suite loads it once from `clusters.yaml`. | `Clusters`, `LoadClusters`, `NewClusters` |
| Scenario | The mesh state of one Gherkin scenario: its namespaces, its optional `RunID`, its deployed workloads and its cluster access. It embeds `*scenario.Scenario`. | `mesh.Scenario`: `Namespace`, `RunID`, `Workload`, `Clusters` |
| Scenario support state | The state of one run: its 8-character hex suffix, its logger, its background work, its checks, its cleanups and its report. It knows nothing about the mesh. | `scenario.Scenario`: `Suffix`, `Logger`, `Go`, `Wait`, `Eventually`, `Cleanup`, `Teardown`, `StopAndKeep`, `Report` |
| Task | The handle for one named piece of work. `Go` and `GoOnce` return it; `Find` looks it up; `Result` waits for its value. | `scenario.Go`, `scenario.GoOnce`, `scenario.Find`, `Task.Result` |
| Cleanup | A named function registered with `sc.Cleanup` right next to the create. `Teardown` stops work, then runs every cleanup newest first. A cleanup can undo anything, not only Kubernetes objects. | `Scenario.Cleanup`, `Scenario.Teardown`, `Scenario.StopAndKeep` |
| Spec | A value that describes one workload, request, gateway request or object check. It has chainable builder methods, getters and `Validate`. It never touches the cluster. | `Workload`, `Request`, `GatewayRequest` (`Gateway()`), `ObjectSpec` (`Object`) |
| Action | A free function that starts mesh work or runs a check. It lives in the file of the spec it takes. | `Deploy`, `ValidateWorkloads`, `EnsureNamespace`, `Find`, `Check`, `CheckGateway`, `CreateObject`, `ValidateObject`, `CheckObject`, `CheckObjectGone` |
| Control plane | The control plane under test. The lab uses a demo stand-in that the framework does not expose. | `controlplane.Approve`, `controlplane.Expose`, `controlplane.VerifyBaseline` |
| Report | One line per named work item, check and cleanup, in start order, with status (`running`, `passed`, `failed`, `skipped`, `stopped`) and duration. | `scenario.Report`, `scenario.Line` |

### Building a scenario

1. Name the workloads in a `Given` step. Each row builds a `Workload` spec and calls
   `mesh.Deploy(sc, w)`, which starts background work at once.
2. State the control-plane actions in `Given` or `When` steps, for example an approval.
   `controlplane.Approve` finds both workloads in the step, starts background work, and waits
   for what it needs inside that work.
3. State the expected results in a `Then` step. The step calls `sc.Wait(ctx)` first, then runs
   `mesh.Check` for every row in parallel until each passes or its time limit ends.
4. If the scenario fails, read the failure summary (see [Reports](#reports)). Work that could
   not run because earlier work failed shows `skipped`, naming the first failed work item.

### Reading a feature file

This is `test/bdd/features/approved-client-only.feature`:

```gherkin
@smoke
Feature: Only the approved client can call a server

  Scenario: Only the approved client can call echo
    Given the workloads:
      | name       | role | namespace |
      | echo       | echo | ns-server |
      | curl       | curl | ns-client |
      | curl-other | curl | ns-client |
    And "curl" is approved to call "echo"
    Then the responses are eventually:
      | from       | to   | path | status |
      | curl       | echo | /    | 200    |
      | curl-other | echo | /    | 403    |
```

Each part of the file maps to one part of the framework:

| Feature file part | Framework part |
|---|---|
| `@smoke` | A tag. `-godog.tags=@smoke` runs only the scenarios with this tag. |
| `Feature:` | A group of scenarios. It has no object in the framework. |
| `Scenario:` | One `mesh.Scenario`. A hook creates it before the scenario and calls `Teardown` (or `StopAndKeep`) after. Up to four scenarios run at the same time. |
| `Given`, `And`, `Then` | A step. godog finds the step function by the sentence text only. `And` is the same as the keyword before it. |
| `the workloads:` | The step function `theWorkloads` in `test/bdd/steps/workloads.go`. |
| A row under `name, role, namespace` | One `Workload` spec. The step calls `mesh.Deploy(sc, w)`, which creates the namespace once via `EnsureNamespace` (and registers its delete cleanup once), applies the objects, and waits for Ready pods. |
| `name` | The workload name. The Deployment, Service and service account use it. |
| `role` | The preset: `echo` is `EchoServer(name)`, `curl` is `CurlClient(name)`. A row with no role needs `image` and gets `NewWorkload(name, image)`. |
| `namespace` | `Workload.In(namespace)`. The scenario adds a random 8-character hex suffix, for example `ns-server-a1b2c3d4`. |
| `cluster`, `image`, `replicas`, `port`, `serviceAccount` | Optional columns. Each calls one `Workload` method: `On`, `Image`, `Replicas`, `Port`, `ServiceAccount`. An empty cell keeps the preset value. |
| `"curl" is approved to call "echo"` | The step function `approve` in `test/bdd/steps/approval.go`. It calls `controlplane.Approve(sc, "curl", "echo")`. |
| `"curl"`, `"echo"` | Workload names from the table. `Approve` and `Check` look them up with `mesh.Find`. |
| `the responses are eventually:` | The step function `responsesEventually` in `test/bdd/steps/responses.go`. |
| A row under `from, to, path, status` | One `Request` spec: `From(from).GET(to, path).Expect(status)`. A status of `000` means no response (`ExpectNoResponse()`). `mesh.Check` polls it with `sc.Eventually`. |
| All the response rows | The step calls `sc.Wait(ctx)` first, then runs every `mesh.Check` in parallel with `scenario.Parallel`. |
| `"echo" is exposed at "echo.example.com"` | The step function `expose` in `test/bdd/steps/gateway.go`. It calls `controlplane.Expose(sc, "echo", "echo.example.com")`. |
| `the gateway responses are eventually:` | The step function `gatewayResponsesEventually` in `test/bdd/steps/gateway.go`. Columns: `host`, `path`, `status`. It waits for setup, then runs each `mesh.CheckGateway` in parallel against the default cluster's ingress gateway. |

The `Given` steps start background work and return at once. Only the `Then` step waits. The
scenario above runs these named items:

| Name | Waits for |
|---|---|
| `namespace ns-server (cluster-1)` | nothing (runs once via `GoOnce`) |
| `namespace ns-client (cluster-1)` | nothing (runs once via `GoOnce`) |
| `deploy echo` | `namespace ns-server (cluster-1)` |
| `deploy curl` | `namespace ns-client (cluster-1)` |
| `deploy curl-other` | `namespace ns-client (cluster-1)` |
| `approve curl -> echo` | policy waits for `namespace ns-server (cluster-1)`; export waits for `namespace ns-server (cluster-1)`, `namespace ns-client (cluster-1)` and `deploy echo` |
| `check curl -> echo GET / wants 200` | `sc.Wait(ctx)` (every item above) |
| `check curl-other -> echo GET / wants 403` | `sc.Wait(ctx)` (every item above) |

### Variables

A feature must run with no change on the lab and on a shared cluster. A value that is different per
environment is a variable: a revision, a trust domain, a gateway host. Each environment sets its
variables under `vars` in its own `bdd.yaml`:

```yaml
vars:
  mesh_rev: default            # the lab; on a shared cluster, for example stable
  trust_domain: cluster.local
  echo_host: echo.example.com
```

```zsh
make bdd CONFIG=work.yaml
```

- A name has letters, digits and `_`, and does not start with a digit. Write names in
  snake_case, like `mesh_rev`. `suffix`, `namespace`, `ENV` and `__loc__` are reserved. A bad
  name fails the run before the first scenario.
- `$name` and `${name}` expand in every table cell and in every doc string. Use `${name}` when
  a letter, digit or `_` comes next: `cfg-${suffix}x`.
- The `jq` column does not expand `$name`, because jq has its own `$`. There, every variable is
  a jq variable: `.data.host == $echo_host`.
- `${namespace:ns-client}` is the real name of a namespace. See
  [Namespace names](#namespace-names).
- `$suffix` is built in. It is the random suffix of the scenario, for example `a1b2c3d4`. Use it
  only in the name of a cluster-scoped object, or to match the `mesh.lab/scenario` label.
- `$$` is a literal `$`. A `$` before a space, a quote, a bracket or the end of the text stays
  as it is. `$1`, `$*` and other shell forms are errors. Write `$$HOME` for a literal `$HOME`
  in a doc string.
- The step puts the value into the YAML as text. If a value can hold `:` or `#`, put the
  variable in quotes: `host: "$echo_host"`.
- An unknown name fails the step at once, before it waits. The error lists the known names.
- Quoted words in a sentence do not expand: `"curl" is approved to call "echo"`.
- A value is text. Put quotes around numbers and booleans: `rev: "1"`.
- The repo `bdd.yaml` is the lab configuration. It sets every variable that a committed feature
  uses.
- The kubectl hints, the DEBUG lines and the failure reports show the values. Do not put
  secrets in variables.

### Creating and checking Kubernetes objects

Features can create any Kubernetes object and check objects with jq expressions.

```gherkin
Scenario: A created object takes its values from variables
  When the object is created:
    """yaml
    apiVersion: v1
    kind: ConfigMap
    metadata: {name: cfg, namespace: ns-server}
    data:
      host: $echo_host
      url: "http://echo.${namespace:ns-server}.svc.cluster.local"
    """
  Then the objects eventually match:
    | resource  | namespace | name | jq                                                                  |
    | configmap | ns-server | cfg  | .data.host == $echo_host                                            |
    | configmap | ns-server | cfg  | .data.url == "http://echo.${namespace:ns-server}.svc.cluster.local" |
    | configmap | ns-server | cfg  | .metadata.labels["mesh.lab/scenario"] == $suffix                    |
```

```gherkin
Scenario: The control plane writes one policy per approval
  Given the workloads:
    | name       | role | namespace | revision  |
    | echo       | echo | ns-server | $mesh_rev |
    | curl       | curl | ns-client | $mesh_rev |
    | curl-other | curl | ns-client |           |
  And "curl" is approved to call "echo"
  Then the objects eventually match:
    | resource            | namespace | name                   | jq                                                                                                 |
    | namespace           |           | ${namespace:ns-server} | .metadata.labels["istio.io/rev"] == $mesh_rev                                                      |
    | authorizationpolicy | ns-server | allow-curl-to-echo     | .spec.rules[0].from[0].source.principals == [$trust_domain + "/ns/${namespace:ns-client}/sa/curl"] |
  And the objects eventually do not exist:
    | resource            | namespace | name                     |
    | authorizationpolicy | ns-server | allow-curl-other-to-echo |
```

Three sentences create and check objects (`test/bdd/steps/objects.go`):

- **`When the object is created:`** expands the variables in one YAML object and creates it in
  the background.
  - A namespaced object gets the scenario namespace: `ns-server` becomes `ns-server-<suffix>`.
    The step creates that namespace first.
  - A cluster-scoped object takes no namespace. Put `${suffix}` in its name, so that two
    scenarios that run at the same time do not use the same name.
  - Set `metadata.name`. `metadata.generateName` is not supported.
  - `kind: Namespace` is not supported. The scenario creates every namespace that a
    `namespace` column or `metadata.namespace` names.
  - To create the object on another cluster, set the annotation `mesh.lab/cluster: <name>`.
    The step removes that annotation before it creates the object.
  - Every object gets the label `mesh.lab/scenario=<suffix>`. When `RUN_ID` is set, it also
    gets `mesh.lab/run=<id>`. The cleanup deletes the object.
- **`Then the objects eventually match:`** takes the columns `resource`, `namespace`, `name`,
  `jq`, and an optional `cluster`. Each row reads one object and tries again until `jq`
  returns exactly one `true`.
- **`Then the objects eventually do not exist:`** takes the columns `resource`, `namespace`,
  `name`, and an optional `cluster`. It tries again until the object is not found.

How to write the cells:

- `resource` takes any name that `kubectl get` takes: `configmap`, `configmaps`, `cm`,
  `authorizationpolicies.security.istio.io`, or a CRD short name such as `hr`. To pin a
  version, write `<plural>.<version>.<group>`: `helmreleases.v2.helm.toolkit.fluxcd.io`.
  Without a version, the check uses the version that the server prefers.
- A resource that the cluster does not have fails at once. It does not wait for the time limit.
- Leave `namespace` empty for a cluster-scoped resource.
- Write `|` as `\|` in a table cell.
- For a status condition, use `any(.status.conditions[]?; .type == "Ready" and .status == "True")`.
  `any` returns one boolean. A `select` can return no value or many values.
- Each row reads the object on its own, at its own time. Use one row for each fact: a failure
  then names the fact. If two facts must be true in the same version of the object, join them
  with `and` in one row.
- A failed check prints a `kubectl ... | jq --arg ...` command that does the same check by hand.

### Namespace names

Each scenario gets its own namespaces: `ns-server` becomes `ns-server-a1b2c3d4`. A feature
writes only the logical name, `ns-server`. It never writes the real name, and it never builds
the real name from `$suffix`.

- A `namespace` column and `metadata.namespace` take the logical name. The scenario adds the
  suffix.
- Everywhere else, `${namespace:ns-server}` is the real name: in every table cell, in every doc
  string and in the `jq` column. In jq, put it inside a string:
  `"/ns/${namespace:ns-client}/sa/curl"`. The `jq` column expands this form and nothing else.
- A namespace check names the namespace in the `name` column:
  `| namespace | | ${namespace:ns-server} | ... |`.
- A real name in a `namespace` column or in `metadata.namespace` fails the step at once:
  `namespace "ns-server-a1b2c3d4" is a real name; write "ns-server"`.
- In Go, `sc.Namespace("ns-server")` returns the real name, and `sc.Expand` expands the form.
- A feature cannot check an object in a namespace that the scenario does not own, such as
  `istio-system`. A `namespace` column always adds the suffix.

### Namespace revision

A namespace can pick its Istio control plane with the `revision` column. The namespace then gets
`istio.io/rev=<revision>` and no `istio-injection` label.

- The first step that uses a namespace sets its revision. "No revision" is a value too.
- A later row in the same namespace can leave `revision` empty or give the same value. A
  different value fails the step at once.
- An object never sets a revision. If an object step uses a namespace first, that namespace has
  no revision.
- On the lab, the istiod with no revision also injects `istio.io/rev=default`. So the lab
  `bdd.yaml` sets `mesh_rev: default`.

### Parallel execution

Each feature file holds one scenario. godog runs scenarios across all files with up to four at
the same time (`Concurrency: 4` in `test/bdd/bdd_test.go`).

Scenarios do not share state:

- Each scenario has its own `Scenario` value and namespaces. The 8-character hex suffix keeps
  them apart (`ns-server-a1b2c3d4` in one scenario, `ns-server-e5f60718` in another).
- Each scenario has its own background work, cleanups and report.
- Scenarios share only the cluster clients in `Clusters`, which are safe for concurrent use.
- Gateway scenarios share one ingress gateway. Use each host in only one scenario at a time
  (the lab has one gateway feature).

Inside a scenario, independent work runs at the same time, for example all deploys in a table
and both parts of an approval.

Logs stay readable in parallel runs. Every log line carries `scenario=<suffix>`, and godog
prints each scenario's step summary in its own block. To run one scenario at a time, pass
`-godog.concurrency=1`:

```zsh
go test ./test/bdd/ -count=1 -v -args -godog.concurrency=1
```

## Prerequisites

Install the tools at the versions in `versions.env`: Go, kind, kubectl, helm, jq and yq.
Run `make tools-check` to compare them with the pins.

## Run

```zsh
make cluster-up istio-install baseline-apply gateway-install check
make bdd
```

`make cluster-up` creates the kind cluster. `make istio-install` and `make baseline-apply` set up
the mesh baseline. `make gateway-install` installs the Istio ingress gateway and its allow policy
in `istio-ingress`. `make check` shows PASS for each of the five baseline settings.

Other targets:

- `make test` runs the unit tests with the race detector. It needs no cluster.
- `make bdd` runs the features against the clusters. It needs a working cluster.
- `make cluster-ready` fails fast unless istiod and the ingress gateway are ready and the
  baseline passes. `make bdd` runs it first.
- `make help` lists all targets.

Pass flags to godog after `-args`. For example, run one tag with one worker:

```zsh
go test ./test/bdd -count=1 -args -godog.concurrency=1 -godog.tags=@smoke
```

To run one feature file, pass `FEATURE`. The path is relative to `test/bdd/`:

```zsh
make bdd FEATURE=features/no-route.feature
```

To label every namespace created by a run with `mesh.lab/run=<id>`, pass `RUN_ID`:

```zsh
make bdd RUN_ID=ci-42
```

`Makefile` passes `BDD_RUN_ID=$(RUN_ID)` to the suite. When `RUN_ID` is empty, namespaces carry
no run label.

The After hook calls `Scenario.Teardown`. It stops running work, then runs registered cleanups
newest first and logs each one at `debug` (see Settings). A failed cleanup logs at `error`.

To keep what a failed scenario created, set `BDD_KEEP_ON_FAIL=1`. The hook then calls
`Scenario.StopAndKeep`, which stops work without running cleanups, and logs what stays:

```text
level=INFO msg="cleanup skipped" scenario=d48a1b2c reason="BDD_KEEP_ON_FAIL=1" kept="revoke curl -> echo, delete namespace ns-client (cluster-1), delete namespace ns-server (cluster-1)"
```

## Choosing the clusters

`clusters.yaml` lists the clusters the tests run on. `make check`, `make cluster-ready`,
and `make bdd` all read it, so it is the one place to change.

```yaml
default: cluster-1
clusters:
  - name: cluster-1
    context: kind-bdd-mesh-1
    kubeconfig: ~/.kube/kind-bdd-mesh-1.yaml   # optional
    lab: true                                  # optional; allows control-plane stand-in writes
```

- `context` is the kubeconfig context of the cluster.
- `kubeconfig` is optional. A relative path is relative to the clusters file, and `~/` is the
  home folder. Without it, the tests use `$KUBECONFIG`, then `~/.kube/config`.
- `lab` is optional and defaults to `false`. Set `lab: true` only on lab clusters where the
  control-plane stand-in (`Approve` and `Expose`) is allowed to write Istio policy.
- To use another file, pass `CLUSTERS`:

```zsh
make bdd CLUSTERS=clusters.dev.yaml
```

The Makefile passes the file to the tests as `MESH_CLUSTERS`, as an absolute path. The lab
setup targets (`cluster-up`, `istio-install`, `baseline-apply`, `gateway-install`) still use the
kind cluster `bdd-mesh-1`.

## Shared clusters

The suite can run on shared clusters without `cluster-admin`. Four controls keep shared clusters safe:

### 1. Run and scenario labels

Every namespace created by the suite carries `mesh.lab/scenario=<suffix>`.
Every object created by `CreateObject` also carries `mesh.lab/scenario=<suffix>` merged into its existing labels.
If you pass `RUN_ID` (for example `make bdd RUN_ID=ci-42`), namespaces and created objects also carry `mesh.lab/run=<id>`.
Pass a unique `RUN_ID` on every CI run so you can find or remove one run's objects without touching other runs.

### 2. Sweep left-over objects (`make sweep`)

If a test process crashes or you used `BDD_KEEP_ON_FAIL=1`, run `make sweep` (`cmd/sweep`) to find and delete left-over scenario namespaces.
`make sweep` is a dry run by default.
It refuses to run unless you pass at least one of `RUN_ID` or `OLDER_THAN`.

```zsh
make sweep OLDER_THAN=2h                  # dry run across all clusters in clusters.yaml
make sweep OLDER_THAN=2h DELETE=1         # delete namespaces older than 2h
make sweep RUN_ID=ci-42 DELETE=1          # delete namespaces from run ci-42
make sweep CLUSTER=cluster-1 OLDER_THAN=2h
```

- Pass `DELETE=1` to delete objects. Any other value (such as `DELETE=0`) stays a dry run.
- Pass `CLUSTER=<name>` to target one cluster from `clusters.yaml`.
- By default, `make sweep` checks namespaces only. Pass `EXTRA_RESOURCES=<resource.group,...>` to include specific cluster-scoped resources.
- `cmd/sweep` refuses `customresourcedefinitions` and never touches `default`, `kube-system`, `kube-public`, `kube-node-lease`, `istio-system`, or `istio-ingress`.
- Before each delete, `cmd/sweep` checks the `mesh.lab/scenario` label, the `-run` and `-older-than` filters, skips terminating objects, and deletes with a UID precondition and background propagation.
- On shared clusters, set `OLDER_THAN` to at least twice the longest suite run so sweep does not delete an active run.

### 3. Least-privilege RBAC roles

`manifests/rbac/` holds four ClusterRoles so you do not need `cluster-admin`:

- `bdd-mesh-verify` (`verify.yaml`): read-only verification (`make check`, `make cluster-ready`, request, gateway, and object checks).
- `bdd-mesh-deploy` (`deploy.yaml`): data-plane runs on shared clusters (everything in `verify`, plus creating and deleting namespaces, workloads, and ConfigMaps).
- `bdd-mesh-lab` (`lab.yaml`): extra Istio write rules for `internal/controlplane` (`Approve` and `Expose`). Bind it only on lab clusters, alongside `bdd-mesh-deploy`.
- `bdd-mesh-sweep` (`sweep.yaml`): `get`, `list`, and `delete` on namespaces for `make sweep`.

See `manifests/rbac/README.md` for the blast radius and an example `ClusterRoleBinding`.

### 4. Lab guard

`controlplane.Approve` and `controlplane.Expose` write Istio policy as a lab stand-in.
They check `Clusters.IsLab` for every cluster they touch and fail at once before any API call if a cluster is not marked `lab: true` in `clusters.yaml`.
`controlplane.VerifyBaseline` only reads, so it runs on any cluster.

## Settings

`bdd.yaml` sets the time limits, the log level, the gateway and the variables of the suite.
Every key is optional. A missing key keeps the default in the code, so the file lists most keys
as comments.

| Key | Default | What it limits |
|---|---|---|
| `timeouts.check` | `2m` | How long a response check retries |
| `timeouts.checkEvery` | `2s` | The pause between check tries |
| `timeouts.call` | `5s` | One curl try |
| `timeouts.ready` | `2m` | The wait for the pods of a workload to be Ready |
| `timeouts.scenario` | `5m` | One scenario |
| `timeouts.cleanup` | `30s` | The cleanups of a scenario |
| `log.level` | `info` | How much the suite prints: `debug`, `info`, `warn` or `error`, in any case |
| `gateway.address` | empty | Direct `host:port` (no scheme) of the ingress gateway. When empty, the suite port-forwards to `gateway.service` |
| `gateway.service` | `istio-ingress/istio-ingress` | Gateway Service (`<namespace>/<name>`) to port-forward to when `gateway.address` is empty |
| `gateway.port` | `80` | Gateway Service port to port-forward to when `gateway.address` is empty |
| `vars.<name>` | none | A value that features use as `$name`. See [Variables](#variables) |

- The suite logs with the standard `log/slog` text handler, to stderr. Lines show as they
  happen. The levels:
  - `info` tells the story of the feature, about four lines for each scenario: the scenario
    start (with its name and feature file), one line for each check when it is final, and the
    scenario end (with the cleanup counts).
  - `debug` adds the mechanics: each work start and end, each poll try, each object applied,
    each ready wait, each cleanup that ran and the cleanup summary.
  - `error` prints each failure once, at every level: a failed check, a failed work item,
    a failed cleanup, a late cleanup, work that did not stop, or a failed scenario (with the
    command that runs it again).

  ```text
  level=INFO msg="scenario started" scenario=d48a1b2c name="Only the approved client can call echo" feature=features/approved-client-only.feature
  level=INFO msg="check passed" scenario=d48a1b2c task="check curl -> echo GET / wants 200" tries=2 took=2.1s
  level=INFO msg="check passed" scenario=d48a1b2c task="check curl-other -> echo GET / wants 403" tries=2 took=2.1s
  level=INFO msg="scenario ended" scenario=d48a1b2c status=passed took=3.2s cleanup_ran=3 cleanup_failed=0
  ```

  The failure summary is attached to `cucumber.json`.
- A time limit is a Go duration, for example `90s` or `1500ms`. It must be more than zero.
  `call` must be at least `1ms`, because curl can read a smaller limit as no limit.
- The defaults for `call` and `ready` are `mesh.DefaultCallTimeout` and `mesh.DefaultReadyWithin`
  in `pkg/mesh`. The other defaults are constants in `test/bdd/steps/config.go`.
- `make bdd` runs `go test` with `-timeout 1h`, so a long `scenario` value is not cut short by the
  10 minute default of `go test`, and a stuck cluster call cannot hang the run forever. Each
  scenario still has its `scenario` and `cleanup` limits. Keep the total run time under 1 hour.
- An unknown key, a key with no value, or a bad value is an error. The error names the file and
  the key.
- The file is optional. If the default `bdd.yaml` does not exist, the suite uses the defaults.
  A file that you name with `CONFIG` must exist.
- To use another file, pass `CONFIG`:

```zsh
make bdd CONFIG=my-bdd.yaml
```

The Makefile passes the file to the tests as `MESH_CONFIG`, as an absolute path.

## Reports

The reports are in `test/bdd/reports/`. Git ignores this folder.

- `junit.xml`
- `cucumber.json`

A failed scenario logs `scenario failed` (with the failure count and rerun command) and
attaches `failure-summary.txt` to `cucumber.json`. The `scenario ended` line at `info` counts
the cleanups (`cleanup_ran`, `cleanup_failed`). At the `debug` level, each cleanup and a
summary print one line:

```text
level=DEBUG msg="cleanup ran" scenario=d48a1b2c name="delete namespace ns-client (cluster-1)" status=passed took=2ms
level=DEBUG msg=cleanup scenario=d48a1b2c ran=2 failed=0 took=3ms
```

For example, this run changed the expected status of `curl-other` in
`approved-client-only.feature` to 200, so its check fails with 403:

```text
scenario ff2a1b2c
  ✓ work   deploy echo                               +0ms    20.1s
  ✓ work   namespace ns-server (cluster-1)           +0ms    12ms
  ✓ work   deploy curl                               +0ms    14.2s
  ✓ work   namespace ns-client (cluster-1)           +0ms    15ms
  ✓ work   deploy curl-other                         +1ms    15s
  ✓ work   approve curl -> echo                      +1ms    20.2s
  ✓ check  check curl -> echo GET / wants 200        +20.2s  100ms (1 try)
  ✗ check  check curl-other -> echo GET / wants 200  +20.2s  2m0s (59 tries)  gave up after 2m0s, 59 tries: check curl-other -> echo GET /: want HTTP 200, got HTTP 403 (curl exit 0)
rerun: make bdd FEATURE=features/approved-client-only.feature
```

- Each line is one named work item, check or cleanup: its status, kind, name, start offset
  from the start of the scenario, and duration (in milliseconds under one second).
- A failed check says how many tries it made and how the result changed. Errors with the
  same text in a row count as one group, for example
  `2x ... got HTTP 000, then 58x ... got HTTP 403`.
- The `rerun` line runs only the feature file of the failed scenario.
