PSN SERVER — RENDER
====================================

1. Runtime
----------
Runtime: Node
Service Type: Web Service
Instance Type: Free
Region: Oregon

2. Build Command
----------------
npm ci --omit=dev

3. Start Command
----------------
npm start

4. Repository
----------------
https://github.com/PS3-Pro/PSN-Content
Código do servidor: resources/server/ (server.js, package.json).

5. Environment Group
----------------
- Secret Files
 Filename: server-secrets.json
 Content:

## Source layout

- `server.js`: service entry point.
- `auth/`: password change, recovery and email delivery; production-only modules.
- `../tools/`: local setup utilities (not used by the service).

# Recovery email (Modern)
The recovery feature uses transactional HTTPS email, not browser SMTP or a public key.
The existing administrator-authorized reset remains unchanged. Email is required for new accounts and only a
verified address can receive a password-reset code. No addresses/codes are part of profile JSON,
public profile, local storage, or server logs.
 
## Render configuration (all active server instances)
Set these on the Render service as environment variables, or in its existing private
`/etc/secrets/server-secrets.json` configuration. Never commit keys or paste them in public chat.
 
- `RECOVERY_EMAIL_PROVIDER=gmail`, `brevo` or `resend`
- `RECOVERY_EMAIL_FROM`: an email address authorized for transactional sending by the chosen provider.
- `GMAIL_CLIENT_ID`, `GMAIL_CLIENT_SECRET`, `GMAIL_REFRESH_TOKEN` (Gmail only).
- `BREVO_API_KEY` (only for Brevo) or `RESEND_API_KEY` (only for Resend).
- Optional `RECOVERY_EMAIL_HOURLY_LIMIT`: aggregate hourly maximum of 1–300, default 60. A separate persisted cap of 400 reserved sends per rolling 24 hours protects the dedicated Gmail mailbox, including ambiguous or failed delivery attempts; all providers share this conservative cap.
  There is also a maximum of 3 sends per recipient per hour, regardless of PSN ID.
 
### Gmail (recommended for the dedicated account)
The local authorization helper is in `resources/tools/gmail-authorize.cjs`.
Enable Gmail API, configure an External OAuth consent screen, add the dedicated account as a test user and request only `https://www.googleapis.com/auth/gmail.send`. Create a Desktop app OAuth client and download its JSON. Run locally on a desktop with Node.js 18+:

```sh
node ../tools/gmail-authorize.cjs "path/to/client_secret.json"
```

Open the URL printed by the tool in your desktop browser; select nopaystation.database@gmail.com and approve send-only access. The loopback callback uses a randomized port, state and PKCE. The helper creates `gmail-render-config.json` in your working directory; merge those fields into the existing private Render secret file or configure them individually in Environment. Do not overwrite unrelated server values. The helper never sends mail, never prints the refresh token, and refuses to overwrite an existing config.

External projects in Testing issue refresh tokens that expire after seven days for Gmail scopes. Before the long-term deployment, publish the OAuth application as appropriate and follow Google's verification instructions, then authorize again (Google may still require verification; do not bypass policy). Use the dedicated account only. The recommended hourly limit is 60; the server also reserves at most 400 sends per rolling 24 hours. This is below the standard Gmail daily sending limit of 500; provider-specific and anti-spam limits may still apply. The server refreshes its short-lived access token automatically and caches it in memory; revoked credentials must be authorized again. Templates contain branded HTML and plaintext versions.

### Customize recovery emails
Edit [`auth/email-templates.json`](auth/email-templates.json) in the repository and redeploy the server. `verify` controls email verification and `reset` controls password recovery; each has `subject`, `intro` and `codeLabel`. Shared fields control the sender display name (`brand`), header, logo, website URL, button, expiry notice and footer. Both HTML and plain text use the same copy. Keep the expiry notice consistent with the server's actual 10-minute expiry and single-use codes. No Google/Render credential changes are needed for copy edits.

Google: https://developers.google.com/identity/protocols/oauth2/native-app
Gmail: https://developers.google.com/workspace/gmail/api/guides/sending

### Other providers
Authorize the sender/domain with the provider first. For Resend, use a verified sending domain.
Brevo: https://help.brevo.com/hc/en-us/articles/208836149-Create-a-new-sender-From-name-and-From-email
Resend: https://resend.com/docs/dashboard/domains/introduction
Provider API: https://developers.brevo.com/reference/send-transac-email or https://resend.com/docs/api-reference/emails/send-email
 
Redeploy all instances. If variables are missing, the Settings email action is disabled and the
login recovery UI reports unavailable without disabling regular login or account creation. The
configuration check does not prove the sender is authorized or the email arrived. Confirm with
a dedicated disposable test account and test mailbox; never reset a real user's password for QA.
 
## Behavior
Registration requires a valid email for new accounts; the address is stored privately as pending
in the account-creation transaction, even when the provider is unavailable. Verification is requested
after successful creation, and only verified addresses enable reset. Existing sign-ins need no email. Existing accounts use Settings > Account > Recovery Email; changing it requires the
current password and proof of the new email. The previous verified email remains active until
verification succeeds. Forgot Password requests the exact PSN ID and verified email and returns
the same generic response for missing/mismatched accounts. Codes are random 96-bit hex strings,
expire after 10 minutes, and are stored hashed in private tables, bound to the credential version.
The successful reset consumes the code and changes the password in the same transaction, revokes
sessions and preserves profile data. Email delivery is asynchronous for recovery requests; a generic
success message does not confirm actual delivery. Provider errors never expose recipients or codes.
