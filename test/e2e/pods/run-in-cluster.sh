#!/usr/bin/env bash
# Run the pod e2e harness INSIDE minikube, as a Job next to the pipeline it
# drives. The load generator and the oracle then reach MySQL and Trino
# directly (see incluster_test.go) instead of through a kubectl port-forward.
#
#   make e2e-pods-test                                   # every scenario
#   RUN='^TestProductionReadinessChaos$' make e2e-pods-test
#   URUTAU_E2E_PROFILE=full RUN='^TestProductionReadinessMatrix$' TIMEOUT=240m make e2e-pods-test
#   URUTAU_E2E_PROFILE=full-100k RUN='^TestProductionReadinessChaos$' TIMEOUT=40m make e2e-pods-test
#
# Needs `make e2e-pods-up` (the stack and the operator) and `make
# e2e-pods-image` (this harness as urutau-e2e:dev). The test's output streams
# here; its artifacts (diagnostics, logs) are copied to $ARTIFACTS, and the
# script exits with the test binary's code.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$ROOT"

KUBECTL="${KUBECTL:-kubectl}"
NS=e2e
JOB="${JOB:-urutau-e2e}"
IMAGE="${E2E_IMAGE:-urutau-e2e:dev}"
RUN="${RUN:-.}"
TIMEOUT="${TIMEOUT:-90m}"
ARTIFACTS="${ARTIFACTS:-$ROOT/.e2e-artifacts/$(date +%Y%m%d-%H%M%S)}"

if ! minikube image ls 2>/dev/null | grep -q "$IMAGE"; then
  echo "error: image $IMAGE is not loaded into minikube; run: make e2e-pods-image" >&2
  exit 1
fi

"$KUBECTL" apply -f test/e2e/pods/k8s/runner/rbac.yaml >/dev/null
# Foreground: the call returns once the Job's Pod is gone too. A Pod left
# terminating would be picked below as if it were the new run's.
"$KUBECTL" -n "$NS" delete job "$JOB" --ignore-not-found --wait=true --cascade=foreground >/dev/null

# Scenario knobs pass through as env; empty ones are left unset.
envs=""
for v in URUTAU_E2E_PROFILE URUTAU_E2E_SEED URUTAU_E2E_TABLES URUTAU_E2E_PODS_IMAGE URUTAU_E2E_RELEASE_IMAGE; do
  if [ -n "${!v:-}" ]; then
    envs+="            - {name: $v, value: \"${!v}\"}"$'\n'
  fi
done
# The benchmark's configuration (BENCH_CONFIG=<file>, test/e2e/pods/bench) is
# a JSON document: it travels as base64, which needs no quoting in YAML.
if [ -n "${BENCH_CONFIG:-}" ]; then
  envs+="            - {name: URUTAU_BENCH_CONFIG, value: \"$(base64 -w0 < "$BENCH_CONFIG")\"}"$'\n'
  envs+="            - {name: URUTAU_BENCH_REVISION, value: \"$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || true)\"}"$'\n'
fi

# The container runs the tests, records the exit code, then waits for this
# script to copy the artifacts out (the files die with the Pod).
"$KUBECTL" apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $JOB
  namespace: $NS
spec:
  backoffLimit: 0
  template:
    metadata:
      labels: {app: urutau-e2e}
    spec:
      serviceAccountName: e2e-runner
      restartPolicy: Never
      containers:
        - name: e2e
          image: $IMAGE
          imagePullPolicy: Never
          command: ["sh", "-c"]
          args:
            - |
              pods.test -test.v -test.count=1 -test.timeout=$TIMEOUT -test.run '$RUN'
              echo \$? > /artifacts/.exit
              while [ ! -f /artifacts/.collected ]; do sleep 2; done
          env:
${envs}          resources:
            # The oracle holds every row the workload wrote: the full profile
            # (3 x 1M rows with payloads) needs several GiB. CPU has no
            # limit, so the request only reserves: at 2 CPU the pipeline's
            # KEDA peak outgrew the 16-CPU node, and a worker killed by the
            # chaos stayed Pending for minutes (chaos-1M-521691a).
            requests: {cpu: 500m, memory: 4Gi}
            limits: {memory: 12Gi}
          volumeMounts:
            - {name: artifacts, mountPath: /artifacts}
      volumes:
        - {name: artifacts, emptyDir: {}}
EOF

"$KUBECTL" -n "$NS" wait --for=condition=Ready pod -l job-name="$JOB" --timeout=300s >/dev/null
POD="$("$KUBECTL" -n "$NS" get pod -l job-name="$JOB" -o jsonpath='{.items[0].metadata.name}')"
echo "==> $JOB running as $POD (run=$RUN timeout=$TIMEOUT)"

"$KUBECTL" -n "$NS" logs -f "$POD" &
LOGS=$!
trap 'kill $LOGS 2>/dev/null || true' EXIT

until code="$("$KUBECTL" -n "$NS" exec "$POD" -- cat /artifacts/.exit 2>/dev/null)"; do
  # The container itself can die before writing .exit (OOM-killed, evicted):
  # the Pod then stops Running and exec keeps failing, so report it.
  phase="$("$KUBECTL" -n "$NS" get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || echo Gone)"
  if [ "$phase" != "Running" ] && [ "$phase" != "Pending" ]; then
    reason="$("$KUBECTL" -n "$NS" get pod "$POD" -o jsonpath='{.status.containerStatuses[0].state.terminated.reason}' 2>/dev/null)"
    echo "error: $POD ended ($phase${reason:+, $reason}) before the tests recorded their exit" >&2
    exit 1
  fi
  sleep 10
done
sleep 2 # let the log stream drain

mkdir -p "$ARTIFACTS"
"$KUBECTL" -n "$NS" cp "$POD:/artifacts" "$ARTIFACTS" >/dev/null 2>&1 || echo "warning: artifact copy failed" >&2
"$KUBECTL" -n "$NS" exec "$POD" -- touch /artifacts/.collected
echo "==> exit $code; artifacts in $ARTIFACTS"
exit "$code"
