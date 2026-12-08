---
"@magnitudedev/cli": patch
---

Make Hugging Face sign-in preparation part of its cancellable flow so a delayed device-authorization response cannot restart polling after cancellation or replace a newer sign-in attempt.
