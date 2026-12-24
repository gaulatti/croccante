import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import {parse} from 'yaml';
import {allowed} from './workflow-expressions.mjs';

// Parses the real deploy.yml and evaluates its gates with GitHub's expression engine (croccante#48-2).
const deploy = parse(readFileSync(new URL('../workflows/deploy.yml', import.meta.url), 'utf8'));

// The push or dispatch context. A dispatch may carry the target input.
function context({event = 'push', shipped = 'true', build = 'success', target} = {}) {
  const inputs = target === undefined ? undefined : {target};
  return {github: {event_name: event, event: {inputs}}, needs: {build: {result: build, outputs: {shipped, digest: `sha256:${'b'.repeat(64)}`}}}};
}

// croccante#52-3: deploy-kubernetes is the only deploy job.
const gates = {build: deploy.jobs.build.if, deploy: deploy.jobs['deploy-kubernetes'].if};
const evaluate = (job, options) => allowed(gates[job], context(options), {success: true});

test('a push to main builds and deploys the shipped commit to Kubernetes without waiting for CI', () => {
  assert.equal(evaluate('build', {}), true);
  assert.equal(evaluate('deploy', {}), true);
});

test('the SSH deploy job is gone; deploy-kubernetes is the only deploy job (croccante#52-3)', () => {
  assert.deepEqual(Object.keys(deploy.jobs).sort(), ['build', 'deploy-kubernetes']);
  assert.equal(deploy.jobs.deploy, undefined);
  assert.equal(deploy.jobs['deploy-kubernetes']['runs-on'], 'ubuntu-latest');
  assert.equal(deploy.jobs['deploy-kubernetes'].needs, 'build');
});

test('no job reads /opt/croccante or uses SSH (croccante#52-3)', () => {
  const text = readFileSync(new URL('../workflows/deploy.yml', import.meta.url), 'utf8');
  for (const [name, job] of Object.entries(deploy.jobs)) {
    const body = JSON.stringify(job);
    assert.doesNotMatch(body, /\/opt\/croccante/, name);
    assert.doesNotMatch(body, /ssh-action|SERVER_HOST|SERVER_SSH_KEY/, name);
  }
  assert.doesNotMatch(text, /appleboy\/ssh-action/);
});

test('the target input is kept only to choose cumulus-emergency', () => {
  const target = deploy.on.workflow_dispatch.inputs.target;
  assert.equal(target.type, 'choice');
  assert.deepEqual(target.options, ['helix', 'cumulus-emergency']);
  assert.equal(target.default, 'helix');
  assert.equal(allowed(gates.deploy, context({event: 'workflow_dispatch', target: 'helix'})), true);
  assert.equal(allowed(gates.build, context({event: 'workflow_dispatch', target: 'cumulus-emergency'})), true);
  assert.equal(allowed(gates.deploy, context({event: 'workflow_dispatch', target: 'cumulus-emergency'})), false);
});

test('deploy-kubernetes pins the digest, applies the helix overlay and waits for the Rollout', () => {
  const steps = deploy.jobs['deploy-kubernetes'].steps;
  const runs = steps.map(step => step.run || '').join('\n');
  const pin = steps.find(step => (step.run || '').includes('kustomize edit set image'));
  assert.equal(pin['working-directory'], 'deploy/k8s/overlays/helix');
  assert.equal(pin.env.DIGEST, '${{ needs.build.outputs.digest }}');
  assert.match(pin.run, /kustomize edit set image "ghcr\.io\/gaulatti\/croccante=\$\{IMAGE\}@\$\{DIGEST\}"/);
  assert.match(runs, /kubectl apply -k deploy\/k8s\/overlays\/helix/);
  assert.match(runs, /kubectl argo rollouts status croccante -n croccante/);
  assert.doesNotMatch(runs, /kubectl argo rollouts promote/);
  assert.ok(runs.indexOf('kustomize edit set image') < runs.indexOf('kubectl apply -k'), 'the digest is pinned before the apply');
});

test('any other event never builds or deploys', () => {
  for (const event of ['pull_request', 'workflow_run', 'issue_comment']) {
    assert.equal(evaluate('build', {event}), false, event);
    assert.equal(evaluate('deploy', {event}), false, event);
  }
});

test('a manual dispatch builds and deploys', () => {
  const dispatch = {github: {event_name: 'workflow_dispatch', event: {}}, needs: {build: {result: 'success', outputs: {shipped: 'true'}}}};
  assert.equal(allowed(gates.build, dispatch), true);
  assert.equal(allowed(gates.deploy, dispatch), true);
});

test('a commit that changes nothing shipped builds the decision but deploys nothing', () => {
  assert.equal(evaluate('build', {shipped: 'false'}), true);
  assert.equal(evaluate('deploy', {shipped: 'false'}), false);
});

test('a failed build never deploys', () => {
  assert.equal(evaluate('deploy', {build: 'failure'}), false);
});

test('only a push to main and a dispatch start the workflow', () => {
  assert.deepEqual(Object.keys(deploy.on).sort(), ['push', 'workflow_dispatch']);
  assert.deepEqual(deploy.on.push.branches, ['main']);
  assert.equal(deploy.on.push.paths.length, 17);
});

test('the ship filter lists exactly the shipped paths of push.paths', () => {
  const ship = deploy.jobs.build.steps.find(step => step.id === 'ship');
  const pattern = ship.run.match(/^\s+(Dockerfile\|[^\n]*)\)\s*$/m)[1];
  assert.deepEqual([...pattern.split('|')].sort(), [...deploy.on.push.paths].sort());
  assert.match(ship.run, /git diff --name-only HEAD\^ HEAD/);
  assert.equal(deploy.jobs.build.steps[0].with.ref, '${{ env.SHIP_SHA }}');
});

test('the build job exports the digest the deploy pins', () => {
  assert.equal(deploy.jobs.build.outputs.digest, '${{ steps.build.outputs.digest }}');
  assert.equal(deploy.jobs.build.steps.find(step => step.id === 'build').uses, 'docker/build-push-action@v6');
});
