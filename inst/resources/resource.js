var dsImaging = {
  settings: {
    title: "Imaging collections",
    description: "Released filesystem or S3 collections from dsimaging-store.",
    web: "https://github.com/isglobal-brge/dsImaging",
    categories: [{name: "imaging", title: "Imaging", description: "Patient-aware released collections"}],
    types: [{
      name: "imaging-collection",
      title: "Released imaging collection",
      description: "Paste the Resource settings JSON printed by dsimaging-store. The release stays pinned until this Resource is updated.",
      tags: ["imaging"],
      parameters: {
        "$schema": "http://json-schema.org/schema#", type: "array",
        items: [{key: "settings", type: "string", title: "Collection settings JSON",
          description: "The complete settings JSON from the manager's Resource screen."}],
        required: ["settings"]
      },
      credentials: {
        "$schema": "http://json-schema.org/schema#", type: "array",
        items: [
          {key: "access_key", type: "string", title: "S3 access key", description: "Empty for filesystem or a node IAM/profile chain."},
          {key: "secret_key", type: "string", format: "password", title: "S3 secret key"},
          {key: "session_token", type: "string", format: "password", title: "S3 session token", description: "Only for temporary credentials; they expire. Prefer a renewing node role/profile."},
          {key: "profile", type: "string", title: "AWS SDK profile", description: "Optional prepared compute profile, including source_profile or credential_source role chains."}
        ]
      }
    }]
  },
  asResource: function(type, name, params, credentials) {
    if (type !== "imaging-collection") return undefined;
    var settings = JSON.parse(params.settings);
    var previous = settings.resource || {};
    var manifest = settings.collection_uri || settings.manifest_uri;
    if (typeof manifest !== "string") throw new Error("Collection settings need a manifest URI.");
    manifest = manifest.replace(/\/(resource|manifest)\.ya?ml$/, "/collection.json");
    var match = manifest.match(/\/collections\/([a-z0-9][a-z0-9._-]*)\/revisions\/([A-Za-z0-9][A-Za-z0-9._-]*)\/collection\.json$/);
    if (!match || (settings.revision && settings.revision !== match[2]) ||
        (settings.collection_id && settings.collection_id !== match[1])) throw new Error("Collection settings must name one released revision.");
    var query = {manifest: manifest, revision: match[2]};
    if (settings.manifest_sha256) query.sha256 = settings.manifest_sha256;
    if (manifest.indexOf("s3://") === 0) {
      var old = {};
      if (previous.url && previous.url.indexOf("?") >= 0) {
        previous.url.split("?")[1].split("&").forEach(function(pair) {
          var at = pair.indexOf("=");
          old[decodeURIComponent(pair.slice(0, at))] = decodeURIComponent(pair.slice(at + 1));
        });
      }
      var config = settings.s3 || settings.storage || {};
      var registry = settings.registry || {};
      var routes = Object.keys(registry).map(function(key) { return registry[key]; }).filter(function(entry) {
        return entry && entry.manifest_uri === settings.manifest_uri;
      });
      var route = routes.length === 1 ? routes[0] : {};
      ["endpoint", "region", "addressing_style", "sse", "kms_key_id", "use_dual_stack"].forEach(function(field) {
        if (config[field] !== undefined) query[field] = config[field];
        else if (old[field] !== undefined) query[field] = old[field];
        else if (route[field] !== undefined) query[field] = route[field];
      });
    }
    credentials = credentials || {};
    var secret = credentials.secret_key || previous.secret || null;
    if (credentials.session_token || credentials.profile) {
      var auth = {};
      if (secret) auth.secret_access_key = secret;
      if (credentials.session_token) auth.session_token = credentials.session_token;
      if (credentials.profile) auth.profile = credentials.profile;
      secret = JSON.stringify(auth);
    }
    return {
      name: name,
      url: "imaging+collection://" + match[1] + "?" + Object.keys(query).map(function(key) {
        return key + "=" + encodeURIComponent(String(query[key]));
      }).join("&"),
      identity: credentials.access_key || previous.identity || null,
      secret: secret
    };
  }
};
