# Recovery email (Modern)
The recovery feature uses transactional HTTPS email, not browser SMTP or a public key.
The existing administrator-authorized reset remains unchanged. Email is required for new accounts and only a
verified address can receive a password-reset code. No addresses/codes are part of profile JSON,
public profile, local storage, or server logs.
 
## Render configuration (all active server instances)
Set these on the Render service as environment variables, or in its existing private
`/etc/secrets/server-secrets.json` configuration. Never commit keys or paste them in public chat.
 
- `RECOVERY_EMAIL_PROVIDER=brevo` or `resend`
- `RECOVERY_EMAIL_FROM`: an email address authorized for transactional sending by the chosen provider.
- `BREVO_API_KEY` (only for Brevo) or `RESEND_API_KEY` (only for Resend).
- Optional `RECOVERY_EMAIL_HOURLY_LIMIT`: aggregate hourly maximum of 1–300, default 60.
  There is also a maximum of 3 sends per recipient per hour, regardless of PSN ID.
 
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
