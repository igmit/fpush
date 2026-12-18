# Fpush

`fpush` is a scalable push server for XMPP implemeting[XEP-0357](https://xmpp.org/extensions/xep-0357.html).
`fpush` can be connected to any XMPP server as a XMPP component using [XEP-0114](https://xmpp.org/extensions/xep-0114.html).


## Table of contents

- [Features](#features)
- [Usage](#usage)
- [XMPP API](#xmpp-api)
- [Configuration](#configuration)
- [Structure](#structure)
- [Clustering](#clustering)
- [Compilation](#compilation)
- [Compilation Flags](#compilation-flags)
- [Expandability](#expandability)
- [Systemd](#systemd)


<a name="features"></a>
## Features

* Supported push platforms
  * Apple APNS
  * Google FCM
* Multi app / platform support on a single XMPP domain/JID
* Configurable token ratelimiting

<a name="usage"></a>
## Usage

```
./fpush settings.json
```

<a name="xmpp-api"></a>
## XMPP API

This appserver implements [XEP-0357](https://xmpp.org/extensions/xep-0357.html) commands for sending actual push notifications.
`fpush` does not require devices to register for push before usage like other appserver implementations.

`fpush` expects each push IQ to include the push token of the device to be woken up, as well as the info to which push module the token applies.
Hence, push messages can be enabled by a client at their XMPP server as follows:
```XML
<iq type='set' id='x43'>
  <enable xmlns='urn:xmpp:push:0' jid='###pushServerComponentJid###' node='###DevicePushToken###'>
    <x xmlns='jabber:x:data' type='submit'>
      <field var='FORM_TYPE'><value>http://jabber.org/protocol/pubsub#publish-options</value></field>
      <field var='pushModule'><value>##pushModuleName###</value></field>
    </x>
  </enable>
</iq>
```

If the `pushModule` identifier is missing in the publish-options, `fpush` will instead selected the default push module as configured.

#### Error replies

XMPP servers remove a device's push registration when the app server answers with an error that is not of type `wait` (ejabberd's `mod_push` and Prosody's `mod_cloud_notify` both do this).
`fpush` therefore only uses `cancel` when the token itself is the problem:

| Situation | Reply |
|---|---|
| Push sent, or dropped by the ratelimit | `result` |
| Ordinary message token reported invalid by APNS/FCM, or blocked for that reason | `cancel` / `policy-violation` |
| Duplicate, throttled or invalid PushKit invitation | `result` |
| No free APNs request slot | `wait` / `internal-server-error` |
| Malformed push IQ | `cancel` / `bad-request` |
| Push endpoint unreachable or temporary push error | `wait` / `internal-server-error` |
| Token blocked after an unclassified push error | `wait` / `internal-server-error` |
| `pushModule` not configured | `wait` / `internal-server-error` |
| Publish options in an unexpected format | `wait` / `bad-request` |

<a name="configuration"></a>
### Configuration

```json
{
    "component": {
        "componentHostname": "<ComponentJid>",
        "componentKey": "ARandomComponentKeySetInsideTheXMPPServer",
        "serverHostname": "<XMPP-Server>",
        "serverPort": <XMPP-Server Component Port>
    },
    "pushModules": { // map of configured push modules
        "monalProdiOS": { // push module identifier that is later set inside the push iqs as "pushModule"
            "type": "apple", // push module type
            "is_default_module": true, // Use this push module in case no pushModule was defined in a push iq msg
            "apns": {
                "certFilePath": "<Path to p12 file>",
                "certPassword": "<cert password>",
                "topic": "<app bundle id>"
            },
            "ratelimit": {
                "ratelimitTime": "20s", // minimal duration between two pushes
                "ratelimitCleanupInterval": "300s", // time how long old and unseen tokens should be keept inside the ratelimit cache before removal
                "enabled": true // optionally disable ratelimit. Not advised for apple apns
            }
        },
        "someAndroidApp": {
            "type": "google",
            "is_default_module": false,
            "fcm": {
                "fcmSecretPath": "<Path to json from google>"
            }
        },
    },
    "timeout": {
        "xmppconnectionError": "20s" // time to wait after XMPP component connection failed before reconnecting
    }
}
```

The configuration contains `component` and `pushModules`. You can also set `timeout` for the XMPP connection and `apnsLimits` for Apple delivery.

### `apnsLimits`

Add this optional object at the **top level** of `settings.json`, alongside `pushModules`. The example shows the defaults. You can override individual fields and restart fpush without rebuilding. All values must be positive integers. Unknown fields inside `apnsLimits` fail startup.

```json
{
    "apnsLimits": {
        "maxConcurrentRequests": 100,
        "voipPerDevicePerMinute": 5,
        "voipPerDomainPerSecond": 30,
        "voipDuplicateSeconds": 60,
        "voipInvalidTokenSeconds": 86400,
        "voipCooldownSeconds": 60
    }
}
```

- `maxConcurrentRequests` caps simultaneous outgoing Apple requests across calls, ordinary alerts, modules and aliases in one process. A full gateway returns a temporary XMPP error immediately. It does not queue the request.
- The two VoIP rates count APNs attempts in rolling windows. Each recipient account domain shares its allowance across modules. Each PushKit token shares its allowance across domains for the same topic and APNs environment. Failed sends count. Suppressed requests consume neither allowance.
- `voipDuplicateSeconds` suppresses identical encrypted invitations to one device while delivery is pending and for this many seconds after APNs accepts them. A transient failure allows retry within the rate limits. Only the phone can match a freshly encrypted copy by call ID.
- `voipInvalidTokenSeconds` suppresses a PushKit token after HTTP 410, `BadDeviceToken` or `DeviceTokenNotForTopic`. A replacement token works immediately. A device throttle from Apple triggers `voipCooldownSeconds`. Neither affects the ordinary message token.

To inspect suppression reasons, add `fpush_apns::limits=debug` to `RUST_LOG`. These entries include the domain and omit tokens and payloads.

VoIP limits apply to domains enabled in [`voipDomains`](#voipdomains-experimental-ios-incoming-calls). Keep that list restricted to trusted servers. Limits are held in memory, reset on restart and apply independently on each replica. The gateway tracks up to 65,536 active device windows and 65,536 pending or recently accepted invitations. At capacity, requests needing more space receive a temporary error. The separate token block cache evicts the least recently used entry at the same size.

### `component`

This section describes all config parameters for the XMPP component connection to the XMPP server handling all S2S connections.

#### `componentHostname`

JID of the pushserver.
Must match the component JID configured on the XMPP server.

#### `componentKey`

The component handshake element as configured on the XMPP server

#### `serverHostname`

Hostname or IP address of the XMPP component endpoint (Usually the XMPP server that handles all S2S connections)

#### `serverPort`

Port of the XMPP component endpoint configured on the XMPP server.

### `pushModules`

Map of all push modules that should be loaded on start.
Each push module can either be for apple APNS or for googles FCM.
Each push module is identified by the key specified in the map.
This identifier is later used by clients to specifiy which of the configured push modules should be selected when an XMPP IQ is received by `fpush`.

Each push module consists of a `type` element.
Currently `apple` and `google` are supported.

#### `is_default_module`

If set to true, this push modules is used if an XMPP IQ was received that does not include any push module identifier.
Only one push module can be configured as the default module.

#### `ratelimit`

Ratelimits for push tokens can be configured per push module.

##### `enabled`

Enable or disable ratelimiting for tokens
It is not advised to disable the ratelimiting

##### `ratelimitTime`

Minimum time between pushes to a token. The next push request within that interval can queue a send for the end of the interval. Additional FCM requests add their account hints to the queued wake. Other push modules drop additional requests while a send is queued. fpush acknowledges the additional requests in both cases.

##### `ratelimitCleanupInterval`

`fpush` caches the last timestamp when an push messages was sent for an token per push module to implement the ratelimit.
This cache is cleaned every 300 seconds.
On each cleaning run, tokens that were send more than `ratelimitCleanupInterval` ago are removed to free up memory space.

#### `apns`

This section describes all apns related push options.

##### `certFilePath``

Path to the p12 certificate that should be used to connect to the APNS API.

##### `certPassword`

Passwort of the p12 certificate.

##### `topic`

Bundle ID of the main app.

##### `environment`

APNS environment to use. Supports `production` and `sandbox`. Default: `production`

##### `voipDomains` (experimental iOS incoming calls)

Optional array of exact, trusted **recipient account server domains** in the existing Apple module's `apns` object. An absent or empty array disables this feature. For example, add this property alongside `topic` and `environment` in `settings.json`:

```json
"voipDomains": ["example.org"]
```

Keep the normal app topic, e.g. `app.mpjabber.ios`. Use a certificate covering both the app and its `.voip` topic, and the APNs environment matching the signed app. Restart fpush after changing the configuration. Only allow servers you trust to identify actual calls. They can initiate system ringing and are responsible for authenticating the registration.

- fpush advertises `urn:mpjabber:push:voip:0#<module-name>` to clients on allowed domains. The iOS client registers a separate PushKit device token as `mpjabber#voip-token` in the publish options. Its ordinary APNs token stays in the XEP-0357 node.
- The account host must support [Tigase encrypted push](https://xeps.tigase.net/docs/push-notifications/encrypt/) including Jingle proposals. Recent Prosody deployments can enable [mod_cloud_notify_encrypted](https://modules.prosody.im/mod_cloud_notify_encrypted) with working AES-GCM authentication tags. The AES key belongs in the enable request, outside publish options. The gateway never needs it.
- Only a domain JID on the list can publish an encrypted `type="voip"` notification for this path. The gateway forwards its IV and ciphertext immediately to APNs using the PushKit token, `voip` push type, `.voip` topic and expiration zero. Calls bypass message delays and use [`apnsLimits`](#apnslimits). Dropped calls are acknowledged. Transport and provider failures return a temporary error so the account keeps its message registration.
- At info level check for `APNs accepted VoIP push`. This confirms provider acceptance only. Check actual ringing and answering on a physical iPhone. Keep logs private as other push paths can log device tokens.

#### `fcm`

This section describes all fcm related push options.

##### `fcmSecretPath`

Path to the fcm json file created by google.

FCM sends Android data-only wakes at high priority to support timely chat alerts, including during Doze. Firebase may downgrade priority when wakes routinely produce no visible notification. [Firebase Android message priority](https://firebase.google.com/docs/cloud-messaging/android-message-priority)
Generic wakes use the fixed Android collapse key `fpush`, so FCM can retain the latest queued generic wake per device.
One generic wake lets the app catch up for every account on that device.

Clients can discover account-scoped FCM wakes through the component's `urn:mpjabber:push:fcm-account:0` feature. The client can add a lowercase UUID in the `mpjabber#fcm-account` XMPP push publish option. The account server forwards this opaque registration ID to fpush along with its usual publish options.

The FCM rate limit still applies per push module and device token. An FCM module shares that budget with its `default` alias. Wakes arriving while one send is queued contribute their registration IDs to that send. A scoped wake carries up to 32 comma-separated IDs in the FCM `mpjabber_accounts` data field. It omits the collapse key so a wake for one account cannot replace a wake for another. The gateway sends a generic wake when the IDs are missing, ambiguous, or exceed the limit, or when an earlier send failed temporarily or is still unresolved. FCM modules with rate limiting disabled send generic wakes.

Firebase can discard the pending non-collapsible messages at its 100-message offline queue limit. Android clients can use `onDeletedMessages()` to recover from their own message archive. [Firebase queue behavior](https://firebase.google.com/docs/cloud-messaging/customize-messages/collapsible-message-types) · [Android recovery callback](https://firebase.google.com/docs/cloud-messaging/android/receive-messages#override-ondeletedmessages)

### `timeout`

#### `xmppconnectionError`

Time to wait after XMPP component connection failed before reconnecting

<a name="structure"></a>
## Structure

Fpush connects to a single XMPP server, that handles all S2S connections, as a XMPP component using an unencrypted connection.
We thus recommend to either place `fpush` on the same system as the XMPP server or securing the connection between the systems using `IPsec` or `wireguard`.

If the XMPP server is unreachable `fpush` will automatically try to reconnect after the configured time.

<a name="clustering"></a>
## Clustering

`fpush` can be clustered by simply running multiple servers on the same XMPP domain.
Using SRV records S2S traffic can be steered between the servers.

`fpush` currently does not exchange ratelimit information betweeen cluster nodes.
Instead each node manages its own independent ratelimit.
Hence, devices that are registered on more than on XMPP server may, receive push notifications via more than one cluster more frequent than expected.

<a name="compilation"></a>
## Compilation

`fpush` is written in Rust. (https://www.rust-lang.org/tools/install)

### Debug build
```bash
cargo build
```

### Release build
```bash
cargo build --release
```

<a name="compilation-flags"></a>
### Compilation Flags

`fpush` supports several features that can be activated while building using the `--features <Flag1>,<Flag2>` flag.

#### Default features

Currently the following features are enabled by default.
* `random_delay_before_push`
* `enable_apns_support`
* `enable_fcm_support`

The default features can be disabled using `--no-default-features`.

#### Logging

##### release_max_level_warn

Remove all log messages lower than "WARN" from binary to increase speed.

##### release_max_level_info

Remove all log messages lower than "INFO" from binary to increase speed.

#### Push module support

Push modules support for different push vendors can be enabled during compilation.
For improved performance it is adviced to only enable/compile the needed push modules types (e.g. only apns).

##### enable_fcm_support

Enable google fcm support for android devices.

##### enable_apns_support

Enable apple apns support for iOS, iPadOS and macOS devices.

##### enable_demo_support

Enable a simple demo push endpoint used during development.

##### random_delay_before_push

Improve ratelimit acurracy by waiting a random delay before handling each push message.

For each incomming push event fpush spawns a new tokio thread.
Within each thread fpush checks if the supplied token is blocked or if the token is ratelimited.
After a push message was sent for a token, fpush ratelimits the token (if configured) for a configured time to reduce the battery consumption of the remote device.
FCM reserves its next send atomically for each token. Other push modules can use a random async delay to reduce races between requests for the same token.

<a name="expandability"></a>
### Expandability

Fpush can easily be expanded to support further push platforms by creating a new crate implementing the ```PushTrait```.

<a name="systemd"></a>
### Systemd

We recommend running `fpush` as a seperate user without root permissions.

```
[Unit]
Description=Fpush
After=network.target
StartLimitIntervalSec=0

[Service]
Type=simple
Restart=always
RestartSec=10
User=fpush
Group=fpush
LimitNOFILE=131072
WorkingDirectory=/opt/fpush/
Environment=RUST_LOG=info
ExecStart=/opt/fpush/fpush settings.json

[Install]
WantedBy=multi-user.target
```
