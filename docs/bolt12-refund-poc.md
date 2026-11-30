# BOLT12 refund PoC (lnr1)

This document describes the experimental BOLT12 **refund** flow in ldk-server: an LNURL-withdraw–like pattern where a payer issues an `lnr1…` string and a recipient **scans** it to pull funds via BOLT12 onion messaging.

## Flow

```mermaid
sequenceDiagram
    participant Payer as Payer node (owes funds)
    participant User as Recipient wallet
    Payer->>Payer: Bolt12RefundCreate / bolt12-refund-create
    Payer-->>User: lnr1 refund string
    User->>User: Bolt12RefundReceive / bolt12-refund-receive
    User->>Payer: BOLT12 invoice request (onion)
    Payer->>User: Lightning payment
```

Compared to **LNURL-withdraw**:

| | LNURL-withdraw | BOLT12 refund |
|---|---|---|
| Link format | HTTPS + LNURL | `lnr1` bech32 refund |
| Receiver action | Withdraw request | `request_refund_payment` |
| Trust / transport | Web + callback | Onion messages / blinded paths |

## gRPC API

| RPC | Alias | Role |
|-----|-------|------|
| `Bolt12SendRefund` | `Bolt12RefundCreate` | Payer creates `lnr1` + tracks outbound `payment_id` |
| `Bolt12ReceiveRefund` | `Bolt12RefundReceive` | Recipient validates refund, requests invoice, gets `payment_hash` + `bolt12_invoice` |

Permissions match existing BOLT12 refund endpoints (`payments:send` / `invoices:create`).

## CLI (regtest manual test)

Two nodes on regtest with a funded channel and B outbound liquidity:

```bash
# On payer (node B) — create refund link
ldk-server-cli bolt12-refund-create 5000sat --payer-note "owed balance"

# On recipient (node A) — scan and receive
ldk-server-cli bolt12-refund-receive 'lnr1…'
```

Watch `subscribe-events` / `list-payments` for `Bolt12Refund` kind on both sides.

Legacy names `bolt12-send-refund` and `bolt12-receive-refund` remain available.

## Limitations / open questions

- **Reachability**: refund issuer must receive onion messages; blinded paths require announced routes (same constraints as BOLT12 offers).
- **No LNURL bridge**: this PoC does not wrap refunds in LNURL; clients must handle raw `lnr1` strings.
- **`payment_id` on receive** may be absent until ldk-node registers the inbound payment on claimable events.
- **ldk-node**: uses pinned git `f375e4d` (`initiate_refund` / `request_refund_payment` on `Bolt12Payment`); no dependency bump required for this PoC.

## Automated tests

- Unit tests: `ldk-server/src/api/bolt12_refund.rs` (parsing, expiry, amount).
- E2E: `e2e-tests/tests/e2e.rs` — `test_cli_bolt12_refund` (two-node regtest).

```bash
cargo test -p ldk-server
# Full e2e (requires bitcoind): see e2e-tests/README.md
```