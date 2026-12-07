# Known limitations

What WhatsApp does not let this connector do, measured against real accounts.

## What `calls.auto_reject` does not silence

A caller on WhatsApp Web ignores the refusal. The connector writes the same node it writes
for anybody else, WhatsApp routes it, and the browser on the other end goes on ringing.

Twenty-seven calls to a paired account, with every node in both directions captured, divide
on one attribute of the offer and on nothing else -- the caller's `platform`:

| caller | calls | ended by the refusal |
| --- | --- | --- |
| `android` | 22 | every one that had a refusal written into it, in 0.4s to 1.6s |
| `web` | 5 | none |

The two web calls that were left to run ended on their own: one rang its full 89.8s and
ended `timeout`, the other at 11s when the caller hung up. The `call-creator` on a web
offer carries a device suffix and on an Android offer does not, which is how the two tell
apart in a capture, but nothing this connector writes changes the outcome either way.

It matters to whoever reads the inbox rather than to the code: with the policy on, the
operator's phone still rings for somebody who dialled from a browser, and nothing in the
events tells that case apart. Most callers to an inbox dial from a phone, so the policy
does what it says nearly always, and "nearly" is the part worth knowing before somebody
reports it as a bug.

## What an account under Coexistence does not have

A number running [Coexistence](https://docs.360dialog.com/docs/resources/phone-numbers/coexistence),
which is the WhatsApp Business app and the Cloud API on the same number, does not do voice
or video calls, group chats, broadcast lists, disappearing messages, view-once messages,
live location or the catalog. That is the platform's rule and not this connector's: the
call never reaches any linked device, including WhatsApp's own web client, so `call.offer`
is never published and `calls.auto_reject` has nothing to refuse.

Measured on a paired Coexistence account with every node dumped: not one `<offer>` arrived,
across every call placed to it. What did arrive was the other half of the exchange -- two
`<reject>` broadcasts naming calls this device was never offered, one of them
`reason="busy"` -- which is WhatsApp telling a linked device about a call refused somewhere
it could not see. Somebody reading that capture will find call traffic and should not read
it as the offer having been missed.

Nothing on the wire tells such a number apart. Its `<pair-success>` carries the same
`platform` as any other business account and a `<biz>` with only a name, so the connector
cannot detect it and does not guess: inferring it from an absence would mark a healthy new
inbox as limited. A client that onboarded the number knows which path it came in by, and
that is where the warning belongs.

## Calls the connector does not carry

A session connected with `proxy` does not carry the voice of calls, whatever its `calls.answer` says: the call commands are answered `unsupported` and `call.offer` comes without `sdp`. The voice of a call goes to WhatsApp's relays over UDP sockets meowcaller opens itself, which no HTTP or SOCKS5 proxy here carries, so the call would leave from the connector's own address, the one the proxy exists to keep out of it.

Another linked device of the same account can end a call before anybody answers it. Measured on the live bench of #383: a linked device of the called account declined every call 175 ms after the offer, and WhatsApp then ended the call for every device, the caller's phone included, with a terminate whose reason is `rejected_elsewhere`, 0.4 s after the offer. The connector publishes that `call.terminate`, and there is nothing for it to answer. An account whose calls an agent is meant to take should not have a linked device that refuses calls on its own, such as another integration with its own auto-reject.

A call the connector places rings the contact's phone and none of the contact's linked devices: WhatsApp Desktop and WhatsApp Web stay silent, and only the phone can answer. The offer is addressed to the phone alone on purpose (meowcaller patch 0003). With the offer sent to every device, a Desktop or Web left open preaccepts first, and after the phone answers none of the phone's audio reaches the connector. Measured in #380 on 2026-10-07, and again on the bench of #383 on 2026-10-10: a contact with WhatsApp Web open saw the connector's calls on the phone only, while an ordinary call from another phone rang that same Web client. Calls the contact places are a different path: one placed from the phone of a contact with WhatsApp Web open was answered with voice both ways on the same bench.

## Voice notes that are not opus

A voice note goes out as one only when it is opus in an Ogg container. Anything else sent with `voice_note` (an MP3, the AAC a Safari recording produces) goes out as an ordinary audio file, without the voice bubble and its waveform. WhatsApp's Android client refuses to play any other format as a voice note ("something is wrong with the audio file") while WhatsApp Web plays it, and the connector does not transcode: it is a static binary with no audio encoder, and transcoding on every send is a per-message cost the Chatwoot side already turned down. The previous generation, baileys-api, ran every voice note through ffmpeg instead. Measured in #396 on 2026-10-12 with an MP3 recorded in Chatwoot's dashboard.

## A media download that keeps failing for an unknown reason

A media message whose file fails to download with an error the connector does not recognise as permanent is not acknowledged, so WhatsApp delivers it again and the download is retried then. The failures known to be final (the file expired, the file is off the CDN, the bytes do not match the message, the message names no file) publish the message with the file marked unavailable instead. An unrecognised error that repeats on every delivery keeps the message unacknowledged for as long as it repeats, and WhatsApp drops the socket over an unacknowledged message about fifty minutes after delivering it, which redelivers it and starts the cycle again. Making such a failure final needs a count of attempts per message that survives a reconnect, which the connector does not keep, and no such case has been seen. Messages this build cannot address at all (a chat or sender on a server the contract does not name, a stanza with no id) are acknowledged and dropped with a warning instead, since no redelivery changes that answer (#403).

## Saved names a client sees cleared too early, or not at all

A client learns that a contact lost its saved name from a `contact.updated` with `saved_name: null`, sent when the phone's address book no longer has the person. To know whom to clear, the connector keeps a record, per session and per account, of every person it tried to publish with a saved name in a `contact.updated`, and a book read from the device is compared against that record. A name a client learned some other way (a message's `sender`, `contact.resolve`) is not on it, so a book never clears it, race or not, although a contact deleted on the phone while the session is connected is still reported as gone. And a publish that failed can leave on record somebody the client never saw, whose clear the client takes as a no-op (`contract/PROTOCOL.md`, `contact.updated`). The cases below are gaps in that comparison, and in the contact table it reads, that the connector does not close. Each needs an unusual sequence (a failed publish, a number changing hands, the same account paired twice, a crash in the middle of a patch), and each fix attempted so far exposed another case of the same kind or needs a signal whatsmeow does not give, so they are written down here instead. The design of each fix is in #470, #468, #462 and #466.

Names the phone still has can be cleared:

- **A number that changes hands and comes back to the same session.** The record is kept by session and account number, and pairing another account on the session keeps it. When the new holder of a number pairs on the session that held the previous holder, directly or after another account in between, and the record was kept (a logout forgets it, a repair or a new pairing without one does not), the previous holder's record comes back, and the first book clears every name the previous holder gave that the new holder does not have. A different session starts with no record, so pairing the recycled number there clears nothing. Telling them apart needs an identity of the account that survives a new pairing, such as its LID, checked before the record is reused.
- **The same account paired on another session while a book waits.** A book trusts what the device held when it was queued. If the same account pairs on another session in the meantime, the old session's device is removed from the store while that session is still running, and its book reads an empty contact table and clears everybody on the record.
- **The first connection of a new device.** whatsmeow writes the app state version before the contacts of the snapshot, and the book of the first connection decides from that version whether the snapshot is in. If a `Connected` lands between the two writes, the version check passes, and the book is then read on the worker before the contacts are written, that empty table is taken for the phone's book. Whether whatsmeow's event order lets that happen has not been measured (#468, pin `v0.0.0-20261202155347-f9f3b1a41006`).

A clear can miss the client:

- **The record keeps both addresses of a person** (phone and LID) once it knows them, even when the publish that carried both failed and the client got the person by phone alone. A later clear goes by LID, and a client that only knows the phone does not match it to the contact, so the name stays.
- **A queued clear by phone is dropped behind a book** that clears the same row by LID. When the number has a new holder, the clear by phone was the only one that reached that holder, so their name stays.
- **A contact deleted while the device was away** long enough for WhatsApp to send the whole address book (a snapshot) instead of the changes keeps its last name. whatsmeow writes a snapshot with an insert that updates the contacts it carries and leaves the others alone, so the deleted contact's row stays in the contact table with its name, and no book sees the person leave. A device paired anew starts with an empty table and does not have this gap. Closing it needs to know, on this side, that a sync was a snapshot and which contacts it carried (#462).

A name can stay older than the phone's:

- **A crash between two reports of one contact patch.** whatsmeow writes every change of an incremental patch before it reports the first, and does not say when the patch ends. When a patch renames a person to A under their LID and then to B under their number, the report of A copies A to the number's row, and it is the report of B that puts B back. If the process stops between the two reports, or writing B back fails, both rows keep A, and the next book publishes A until the person's next change corrects both. The window runs from the copy of A until B is written back, which is usually short but can last seconds on a slow store, since each of those writes may wait out its deadline. Closing it needs a record of when each row last changed (#466).

Two cost the client a repeated or outdated update, and lose nothing:

- A rename queued while a book reads the app state version goes out first, and the book, which reads the table after it, publishes the same new name again, dated earlier than the rename. The name the client ends with is right, and only the dates are out of order.
- After its last batch, a book removes once more, in one transaction under one deadline, the record rows of the people it cleared, which each batch already removed. A book that clears a great many people can run out of time there after everything was published, and the book goes back on the queue. The retry reads the device and the record again rather than resending what went out: it republishes the names the book still gives, and the clears only for rows still on record, so a client sees names again, and a clear twice only for a person the batches could not take off the record (one LID on record under two numbers).
