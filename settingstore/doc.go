// Package settingstore keeps an app's settings document in a bolttable file:
// one JSON document split into sections, each saved alone under its own
// revision, with secrets sealed at rest, values set in the environment,
// restart marks per component, imports staged as whole files, an upgrade
// chain across releases, and product state derived from the committed
// document.
package settingstore
