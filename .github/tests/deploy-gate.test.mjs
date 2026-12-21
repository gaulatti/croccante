import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import {parse} from 'yaml';
import {allowed} from './workflow-expressions.mjs';

// Parses the real deploy.yml and evaluates its gates with GitHub's expression engine (croccante#48-2).
const deploy = parse(readFileSync(new URL('../workflows/deploy.yml', import.meta.url), 'utf8'));

// The push or dispatch context.
function context({event = 'push', shipped = 'true', build = 'success'} = {}) {
  return {github: {event_name: event, event: {}}, needs: {build: {result: build, outputs: {shipped, digest: `sha256:${'b'.repeat(64)}`}}}};
}

const gates = {build: deploy.jobs.build.if, deploy: deploy.jobs.deploy.if};
const evaluate = (job, options) => allowed(gates[job], context(options), {success: true});

test('a push to main builds and deploys the shipped commit without waiting for CI', () => {
  assert.equal(evaluate('build', {}), true);
  assert.equal(evaluate('deploy', {}), true);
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

test('the image is pinned by digest from the build job, and the state directory is mounted', () => {
  assert.equal(deploy.jobs.build.outputs.digest, '${{ steps.build.outputs.digest }}');
  assert.equal(deploy.jobs.build.steps.find(step => step.id === 'build').uses, 'docker/build-push-action@v6');
  const script = deploy.jobs.deploy.steps[0].with.script;
  const env = deploy.jobs.deploy.steps[0].env;
  assert.equal(env.IMAGE_REF, '${{ env.IMAGE }}@${{ needs.build.outputs.digest }}');
  assert.match(script, /mkdir -p \/opt\/croccante\/fillers \/opt\/croccante\/as-aired \/opt\/croccante\/state/);
  assert.match(script, /--mount type=bind,src=\/opt\/croccante\/state,dst=\/var\/lib\/croccante\/state/);
  assert.equal(deploy.jobs.deploy.needs, 'build');
});
