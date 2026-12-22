# Notifications

The notification-service e-mails the customers when their onboarding completes and when their transfers end. In the Compose stack the e-mails go to Mailpit, which keeps them instead of delivering them: <http://localhost:8025>.

| Event | Topic | E-mail |
|-------|-------|--------|
| `OnboardingCompleted` | `wallet.onboarding.events` | welcome, to the new customer |
| `TransferCompleted` | `wallet.transfer.events` | "transfer done" to the sender, "you received" to the receiver |
| `TransferReversed` | `wallet.transfer.events` | "transfer reversed", with the reason, to the sender |

The transfer-service publishes `TransferCompleted` and `TransferReversed` in the transaction that moves the transfer to COMPLETED or REVERSED, so the event exists exactly when the change does. A rejected transfer moved no money and is not announced.

## Recipients

`OnboardingCompleted` records the customer as the recipient of their account (`recipients`). The demo users of the realm (alice, bob, carol on `acc-001` to `acc-003`) are recipients from the start. An account with no recipient, such as one opened by hand in the ledger, gets no e-mail; the service logs it and moves on.

## Templates

One `html/template` per kind of message (`internal/templates/messages`: `welcome`, `transfer_sent`, `transfer_received`, `transfer_reversed`), inside a shared layout. Each template defines its subject and its body. html/template escapes every value, so a name or a reason cannot inject markup. Amounts are written as customers read them: `R$ 1.234,56` for BRL, `USD 1,234.56` for others.

## Never twice

1. The event is handled through the inbox, and in its transaction the e-mail is queued in `emails` as PENDING, unique by event and recipient: an event delivered again queues nothing more.
2. A sender loop (every `MAIL_SEND_INTERVAL`, 2s) claims a batch with `FOR UPDATE SKIP LOCKED`, marks it SENDING and **commits that before sending**. A crash during the send leaves the e-mail SENDING, and no pass takes it again: an e-mail can be lost, never sent twice. The gauge `notification.emails` by `status` shows any that stay SENDING.
3. Sent is SENT. Refused by the server, it goes back to PENDING and is tried again, up to 5 times, then FAILED: a refusal means the server did not take it, so trying again cannot make a copy.

Each message carries its id as `Message-ID`, so copies could be told apart even downstream.

Found on the way: the sender was configured as `X Wallet <no-reply@…>`, and SMTP's `MAIL FROM` takes the bare address only; Mailpit answered `501 invalid FROM parameter`. The display form now goes in the `From` header and the address in the envelope, with a test against a fake server that refuses the display form, as Mailpit does.
