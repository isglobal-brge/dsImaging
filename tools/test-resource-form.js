// Run from the package root: node tools/test-resource-form.js
const fs = require('fs');
const vm = require('vm');
const assert = require('assert/strict');
const scope = {};
vm.runInNewContext(fs.readFileSync('inst/resources/resource.js', 'utf8'), scope);
const form = scope.dsImaging;
const settings = {
  collection_id: 'fixture', revision: 'r-one',
  manifest_uri: '/site/store/collections/fixture/revisions/r-one/resource.yaml',
  resource: {name: 'images', url: 'imaging+dataset://fixture.r-one'}
};
const build = (s, credentials = {}) => form.asResource('imaging-collection', 'images',
  {settings: JSON.stringify(s)}, credentials);
const file = build(settings);
let query = new URLSearchParams(file.url.split('?')[1]);
assert.equal(query.get('manifest'), settings.manifest_uri.replace('resource.yaml', 'collection.json'));
assert.equal(query.get('revision'), 'r-one');
assert.equal(file.secret, null);
settings.manifest_uri = 's3://test-bucket/collections/fixture/revisions/r-one/manifest.yaml';
settings.resource.url = 'imaging+dataset://r-one?endpoint=https%3A%2F%2Fs3.institution.example&region=eu-west-1';
const s3 = build(settings, {access_key: 'access', secret_key: 'secret', session_token: 'token'});
query = new URLSearchParams(s3.url.split('?')[1]);
assert.equal(query.get('endpoint'), 'https://s3.institution.example');
assert.equal(query.get('region'), 'eu-west-1');
assert.equal(s3.identity, 'access');
assert.deepEqual(JSON.parse(s3.secret), {secret_access_key: 'secret', session_token: 'token'});
assert(!/access|secret|token/.test(s3.url));
settings.resource.url = 'https://armadillo.example/storage/marker';
settings.registry = {schema_version: 1, fixture: {
  manifest_uri: settings.manifest_uri, endpoint: 'https://s3.institution.example', region: ''
}};
const armadillo = build(settings, {profile: 'reader'});
query = new URLSearchParams(armadillo.url.split('?')[1]);
assert.equal(query.get('endpoint'), 'https://s3.institution.example');
assert.equal(query.get('region'), '');
assert.deepEqual(JSON.parse(armadillo.secret), {profile: 'reader'});
assert.throws(() => build({...settings, revision: 'r-other'}));
assert.throws(() => build({...settings, manifest_uri: '/site/store/current.json'}));
console.log('PASS: filesystem, S3, temporary credentials, Armadillo/profile and pinned-release form contracts.');
