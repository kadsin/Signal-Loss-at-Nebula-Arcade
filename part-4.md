# Part 4

The AI moderation system muted a player for saying “gg.” Where in the pipeline would you add a safeguard, and would you fix it at the model layer, the application layer, or both? Why?

First, I will investigate deeply to confirm whether the mistake was caused by the model. If it is, I will add a gatekeeper after the model layer to ensure it does not fail to detect simple and easily understandable harmful text.

---

If you had to cut one requirement from Part 2 under real time pressure, which would you cut, and what would you tell your team lead about the risk you're accepting?

I will stop updating the cache in the worker to reduce the number of invalid transactions. I will explain to my lead that the cache should remain as up to date as possible to prevent users from submitting invalid transactions caused by stale balance data and inconsistencies between displayed and actual values.

---

Kubernetes vs. a simpler deployment (e.g. a couple of beefy VMs) for this workload at current scale (2M req/hr) — which would you actually recommend to Nebula Arcade today, and when would that answer change?

At this scale, I would recommend Kubernetes because it enables automated instance management, automatic scaling to handle varying load, and self-healing capabilities that improve system reliability; however, for a smaller system, I would recommend using VMs due to their simplicity.