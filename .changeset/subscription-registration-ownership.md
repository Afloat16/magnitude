---
"@magnitudedev/cli": patch
---

Retire replaced subscription keepalives and bind each unregister handle to its own registration so reusing a request ID cannot remove a newer subscription or lose shutdown notifications.
