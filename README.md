# DistChat

Distributed real-time chat built with Node.js, WebSockets, one gateway, three chat server replicas, and a central broker.

## Features

- Accounts: usernames are unique (case-insensitive) and protected by a password. Passwords are stored as salted scrypt hashes; sign-in sessions use random tokens kept hashed on the broker.
- Account deletion: signed-in users can delete their own account by confirming their current password. This is permanent and signs out every session. Friendships, friend requests, private chats and pending group join requests involving the account are removed; groups follow the normal leave/succession rules; group history written by the account stays for remaining members. The username is retired forever and cannot be registered again.
- Friend requests: send, accept, decline, cancel, remove.
- Private DMs between accepted friends: send, edit, delete, react, see unread counts.
- Groups: create a group (you become admin), browse groups, request to join, join with the current passkey, leave a group.
- Leaving groups: any member can leave. If the admin leaves while other members remain, the oldest remaining joiner becomes admin and the passkey rotates. If the last member leaves, the group, its messages and its join requests are deleted and the name can be used again. There is no separate group-delete action.
- Group join requests: any signed-in user can ask to join a group without being friends with the admin. The admin approves or declines from the group settings popover; approval adds a normal member without a passkey.
- Group admin: view or regenerate the passkey, answer join requests, remove members, share a group passkey with a friend in a DM.
- Group chat: ordered messages, replies, edits, deletes, reactions, pins, typing indicators, presence, sorting.
- Live system panel: backend map, health, stats, and system history.

## Architecture

- `gateway.js` — public entry point. Serves the app and proxies WebSockets, using round-robin load balancing and health-probe failover across replicas.
- `server.js` — chat replica. Serves the frontend, holds client WebSocket connections, and sends commands to the broker. Three replicas run locally on ports `3101`, `3102`, `3103`.
- `broker.js` — central sequencer. Owns accounts and sessions, assigns every message a global `seq`, maintains the Lamport clock, validates causal replies with vector clocks, answers group join requests, fans events out, and persists state to `data/broker-state.json` using atomic writes and reload on restart.
- `start.js` — starts the broker, all three replicas, and the gateway locally.

## Run

Requires Node.js 20 or newer.

```bash
npm install
npm start
```

Open `http://localhost:8080` (override with `GATEWAY_PORT`).

`render.yaml` is included for deploying the same stack as one Render web service.

## Test

```bash
npm test
```