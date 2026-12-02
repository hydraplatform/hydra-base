# Deprecation notice for hydra-server

Text for the README of the `hydra-server` repository, and for its last release.

---

> **hydra-server is deprecated.**
>
> It was built on Spyne, which is no longer maintained, and it is replaced by
> `hydra_base.server`, part of
> [hydra-base](https://github.com/hydraplatform/hydra-base). The new server
> speaks the same `/json` protocol, so hydra-client-python works unchanged.
> HWI needs one small change (it created Beaker sessions itself), described in
> `running.md`.
>
> Move to it with:
>
>     pip install "hydra-base[server]"
>     hydra-api-server run
>
> What is different (stricter permissions, sessions that expire, no plugins,
> proper HTTP statuses) and how to cut over safely is in
> `doc/server/running.md` and `doc/server/differences.md` in hydra-base.
>
> hydra-server will receive no further changes except security fixes until
> `<date>`, and is then archived.

---

Before archiving, release hydra-server once more with this notice as its
README, and check that no package, Dockerfile or deployment script still
installs `hydra-server`:

    grep -rn "hydra-server\|hydra_server" <deployment repositories>
