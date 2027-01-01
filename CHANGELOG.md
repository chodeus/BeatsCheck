# Changelog

## [1.7.2](https://github.com/chodeus/BeatsCheck/compare/v1.7.1...v1.7.2) (2027-01-01)


### Documentation

* a contributing guide, and the rules for a change ([@chodeus](https://github.com/chodeus)) ([8b56be1](https://github.com/chodeus/BeatsCheck/commit/8b56be1f04aada17be8aae9a6e42b6a4b0f1df25))

## [1.7.1](https://github.com/chodeus/BeatsCheck/compare/v1.7.0...v1.7.1) (2026-12-29)


### Bug Fixes

* **docker:** :latest is built from the newest release, and :nightly from main ([#344](https://github.com/chodeus/BeatsCheck/issues/344)) ([f07dbba](https://github.com/chodeus/BeatsCheck/commit/f07dbba696604d6e9c2c20a47aeee63c40529f69))

## [1.7.0](https://github.com/chodeus/BeatsCheck/compare/v1.6.0...v1.7.0) (2026-12-26)


### Features

* **image:** :nightly follows every merge, and :main is the same image as :latest ([#339](https://github.com/chodeus/BeatsCheck/issues/339)) ([cf9db9d](https://github.com/chodeus/BeatsCheck/commit/cf9db9de574e5c4b4aa933de354ad0880845e523))

## [1.6.0](https://github.com/chodeus/BeatsCheck/compare/v1.5.9...v1.6.0) (2026-12-26)


### Features

* **image:** :latest follows releases, :main follows every merge ([#337](https://github.com/chodeus/BeatsCheck/issues/337)) ([fb1ab45](https://github.com/chodeus/BeatsCheck/commit/fb1ab4590bc0ff262874c08ea96917946f17e3f6))

## [1.5.9](https://github.com/chodeus/BeatsCheck/compare/v1.5.8...v1.5.9) (2026-10-15)


### Bug Fixes

* match a flagged file to a Lidarr track file only when it is that file, so a delete can't remove Lidarr's good copy ([354893c](https://github.com/chodeus/BeatsCheck/commit/354893cc3c1b07e1eb72ba600447f50e3b848d3c))
* say in the Lidarr docs when a delete keeps the stored track file ID ([6829ee0](https://github.com/chodeus/BeatsCheck/commit/6829ee0a70bb5f1163fa1d705fbfe82733deb3b1))

## [1.5.8](https://github.com/chodeus/BeatsCheck/compare/v1.5.7...v1.5.8) (2026-10-15)


### Bug Fixes

* keep the current mode when delete or an unknown mode is saved while the container runs ([35899a6](https://github.com/chodeus/BeatsCheck/commit/35899a6a7f6e914d4e833e011f261b675d586e3a))

## [1.5.7](https://github.com/chodeus/BeatsCheck/compare/v1.5.6...v1.5.7) (2026-10-15)


### Bug Fixes

* apply beatscheck.conf read-backs one at a time, so an older read can't land after a newer save ([a031c04](https://github.com/chodeus/BeatsCheck/commit/a031c043951c2198f60bc63a2c04d828e5fa53f1))
* keep Docker-set variables when the WebUI saves settings, and name the ones it can't apply ([56ac620](https://github.com/chodeus/BeatsCheck/commit/56ac6204b0966d09279099346d28873fa4507cba))
* keep variables set at a path-argument start, and name only the overrides a save posted ([c6a96c6](https://github.com/chodeus/BeatsCheck/commit/c6a96c60bec0ce54c96372fe4755bb8c6493ab94))
* reply with an error when a WebUI save can't read beatscheck.conf back ([51c38be](https://github.com/chodeus/BeatsCheck/commit/51c38bea819614480ab9fa3e741b523e6618d06f))

## [1.5.6](https://github.com/chodeus/BeatsCheck/compare/v1.5.5...v1.5.6) (2026-10-15)


### Bug Fixes

* send a folder delete's tracked files through Lidarr when Lidarr doesn't track the flagged file ([4867d48](https://github.com/chodeus/BeatsCheck/commit/4867d48e3b3bc8f0aba66675d774189d6ba1fb1c))
* skip a folder-delete match when another copy of the file exists, and count a folder only when it is gone ([6871d91](https://github.com/chodeus/BeatsCheck/commit/6871d910e79df824712d6b8e017c95add041c8cc))

## [1.5.5](https://github.com/chodeus/BeatsCheck/compare/v1.5.4...v1.5.5) (2026-10-15)


### Bug Fixes

* keep the whole folder when Lidarr can't list an album's track files ([8c7a4a4](https://github.com/chodeus/BeatsCheck/commit/8c7a4a4e4456938ca017a1d8d013bc5ae38d9b14))
* log a failed Lidarr lookup apart from a failed delete request in auto-delete ([babb368](https://github.com/chodeus/BeatsCheck/commit/babb3680da7b8e8528fd9d018284e7e2bbbcf207))
* look up a file's Lidarr ID again before deleting it, and keep it if Lidarr can't be read ([00e6e66](https://github.com/chodeus/BeatsCheck/commit/00e6e66c9fe4296f35c01cb38289119dbe498a86))
* look up a listed file with no saved details before deleting it ([1265662](https://github.com/chodeus/BeatsCheck/commit/12656623aaa03ccf494d5a2a3ffdf18cb14dc4ee))
* take a folder delete's files from corrupt.txt only ([7cb6ebc](https://github.com/chodeus/BeatsCheck/commit/7cb6ebc934fbe471f1cee8e008f984f27bcdaa9b))

## [1.5.4](https://github.com/chodeus/BeatsCheck/compare/v1.5.3...v1.5.4) (2026-10-14)


### Bug Fixes

* go idle when setup is saved while running, and let a rescan win over an earlier mode save ([da7ca00](https://github.com/chodeus/BeatsCheck/commit/da7ca00b31720eb82f91a44d875a4042bcff0135))
* keep a rescan's mode through the config reload ([277f61d](https://github.com/chodeus/BeatsCheck/commit/277f61dfd507e2d2d480680df1e875553479dc5d))
* re-read the config when a rescan arrives, so a save made just after it still applies ([29db41b](https://github.com/chodeus/BeatsCheck/commit/29db41b61ef2ee5169e4aded6af108ec3bd9ac51))

## [1.5.3](https://github.com/chodeus/BeatsCheck/compare/v1.5.2...v1.5.3) (2026-10-14)


### Bug Fixes

* skip an album's delete when its Lidarr grab history can't be read ([1927039](https://github.com/chodeus/BeatsCheck/commit/19270398aa012ad29eb5d4c42aa53f44d164045d))

## [1.5.2](https://github.com/chodeus/BeatsCheck/compare/v1.5.1...v1.5.2) (2026-10-14)


### Bug Fixes

* keep corrupt.txt sorted by path ([86fb5f9](https://github.com/chodeus/BeatsCheck/commit/86fb5f9d4a65f4bc19dce0dd9362f52da7a8a1db))

## [1.5.1](https://github.com/chodeus/BeatsCheck/compare/v1.5.0...v1.5.1) (2026-10-14)


### Documentation

* correct the Lidarr delete docstring: a failed API delete is skipped, not done directly ([a760a59](https://github.com/chodeus/BeatsCheck/commit/a760a59695cec55668ee5cce559d0ad4fff97084))
* correct the OUTPUT_DIR default, say later scans check only new files, and keep two docstrings to one line ([ac6408a](https://github.com/chodeus/BeatsCheck/commit/ac6408aecc5ae1aaef375c40e4671ce7c4bbbf87))
* credit the stderr check alongside -xerror, and drop the partial-decode false-positive claim ([7156fd3](https://github.com/chodeus/BeatsCheck/commit/7156fd33ac2f0f3b18ee9e203f0fbdf3e04bf5eb))
* drop the power-loss claim for atomic writes and mount music read-write before deleting ([98c8691](https://github.com/chodeus/BeatsCheck/commit/98c8691630c2c6c6c8985dcaea184c60f2019f71))
* list auto-delete and WebUI deletes among the uses that need a read-write mount ([0344d41](https://github.com/chodeus/BeatsCheck/commit/0344d417617afc5ddab8d0defab72389b593b7b9))
* match the code on auto-delete timing, the log sample, the Unraid template, WebUI album deletes and Lidarr ID matching ([624d334](https://github.com/chodeus/BeatsCheck/commit/624d3340dc481c55ea1611abf4ca8f2511a2e02b))
* qualify the wrong-header and other-services claims, and say auto-delete needs a writable mount ([22edaad](https://github.com/chodeus/BeatsCheck/commit/22edaad201219fab0ba125d9b5763e7e8da6129e))
* rescan switches only to report or move, and Lidarr searches for a replacement rather than always finding one ([c02c895](https://github.com/chodeus/BeatsCheck/commit/c02c895b399ca1c245c3473708695befe9468f3a))
* say suffix matching needs one track file to win, and a tie leaves the file unmatched ([3f1b917](https://github.com/chodeus/BeatsCheck/commit/3f1b91797a17f19aa3976c3364c0232f470c9ccd))
* say the CPU throttle doesn't cover disk reads ([7232ad9](https://github.com/chodeus/BeatsCheck/commit/7232ad90c2132303b80cb189c97843ac6fb3a085))
* say the Lidarr delete removes unmatched files directly ([33313eb](https://github.com/chodeus/BeatsCheck/commit/33313eb6f10567cb029d14b7059f91251729f47d))
* say when a Lidarr delete goes ahead without a blocklist entry or deletes only part of an album ([aa0e990](https://github.com/chodeus/BeatsCheck/commit/aa0e99084813c6fe57ef72e6d47bf492b49d5d0d))
* say which files go through Lidarr, how to update, and which ffmpeg runs warn ([5ca427b](https://github.com/chodeus/BeatsCheck/commit/5ca427bbdc0d88aaab4b37952af331e084feba3f))

## [1.5.0](https://github.com/chodeus/BeatsCheck/compare/v1.4.2...v1.5.0) (2026-10-13)


### Features

* explain corrupt reasons in plain English and flag cut-short files ([de75fd9](https://github.com/chodeus/BeatsCheck/commit/de75fd988950d91638ce0279ade63d7f00c2e9fd))


### Bug Fixes

* warn and retry when a check cannot finish, and drop MP2 from the length check ([37491dd](https://github.com/chodeus/BeatsCheck/commit/37491dde66d919f9bd98659615f960662061d150))

## [1.4.2](https://github.com/chodeus/BeatsCheck/compare/v1.4.1...v1.4.2) (2026-10-09)


### Bug Fixes

* let a mounted /etc/localtime set the timezone, and correct docs and workflow secrets ([#299](https://github.com/chodeus/BeatsCheck/issues/299)) ([10897e2](https://github.com/chodeus/BeatsCheck/commit/10897e2cddabcdc5559e365e895c694da772d91c))

## [1.4.1](https://github.com/chodeus/BeatsCheck/compare/v1.4.0...v1.4.1) (2026-10-09)


### Bug Fixes

* check pending re-downloads under the scan lock ([c2a9958](https://github.com/chodeus/BeatsCheck/commit/c2a99585cf18f41d3d5377db29130bc74158228c))
* **delete:** check the music dir delete mode will actually use ([2fa8c71](https://github.com/chodeus/BeatsCheck/commit/2fa8c71b707069d62fc69ecc728378f63450a855))
* start nothing under the scan lock once shutdown begins ([1b45c05](https://github.com/chodeus/BeatsCheck/commit/1b45c053afb003602bf98adffb89fafea28f9dee))

## [1.4.0](https://github.com/chodeus/BeatsCheck/compare/v1.3.5...v1.4.0) (2026-10-09)


### Features

* **webui:** make the login optional ([3c2ee76](https://github.com/chodeus/BeatsCheck/commit/3c2ee76710eabb4ad904bdc5436df45c962fd7c3))


### Bug Fixes

* hold one scan lock across scans, deletes and ignores ([d2570c4](https://github.com/chodeus/BeatsCheck/commit/d2570c475ae3235d922526043d826517be36806b))
* **webui:** drop a delete-job status reply for a job that is no longer open ([809e09e](https://github.com/chodeus/BeatsCheck/commit/809e09e533c21d7b2da456c33b2da1dd4238942d))
* **webui:** drop an overlapping status reply once delete polling has ended ([7a433f8](https://github.com/chodeus/BeatsCheck/commit/7a433f80bc98786347499e18165a31b3269a7a65))
* **webui:** escape selector values and end a lost delete job's polling ([8542ee3](https://github.com/chodeus/BeatsCheck/commit/8542ee30a2dddff16c387b9ea0ae0321d38bd242))

## [1.3.5](https://github.com/chodeus/BeatsCheck/compare/v1.3.4...v1.3.5) (2026-10-09)


### Bug Fixes

* **delete:** start delete mode in rootless containers ([fcdebe0](https://github.com/chodeus/BeatsCheck/commit/fcdebe0e36da78507917be6e22ab692b8a783976))
* **webui:** answer a JSON body that is not an object with 400 ([4fc7323](https://github.com/chodeus/BeatsCheck/commit/4fc73231f5c7a4bde31648ad85ed9f9040a9d05c))
* **webui:** bound the lockout table and X-Forwarded-For parsing, and tighten the trusted-proxy docs ([9bcae22](https://github.com/chodeus/BeatsCheck/commit/9bcae229f0e69f723047b6e4ce8035c2124df009))
* **webui:** key the login lockout on a client X-Forwarded-For can't forge, and count attempts before the password check ([caa660a](https://github.com/chodeus/BeatsCheck/commit/caa660ab7a6d5db613c817a62341a99333bea80e))
* **webui:** refuse a config number that is not finite ([adce5b3](https://github.com/chodeus/BeatsCheck/commit/adce5b3b328d2e2555845c0d1a80dada314d308e))
* **webui:** refuse blank and NUL paths in delete and ignore requests ([9ffa914](https://github.com/chodeus/BeatsCheck/commit/9ffa914adcb7f22f1c6ea2b5b0a7e20a935f9616))
* **webui:** type-check POST body fields and time out stalled clients ([6d0441a](https://github.com/chodeus/BeatsCheck/commit/6d0441a7d307496401c6934366650d8325c13ac9))


### Refactoring

* **webui:** leave the entry text out of the WEBUI_TRUSTED_PROXIES warning ([67b75bc](https://github.com/chodeus/BeatsCheck/commit/67b75bc79f08a45b95a8ec6dd10964e906e6df4e))

## [1.3.4](https://github.com/chodeus/BeatsCheck/compare/v1.3.3...v1.3.4) (2026-09-24)


### Bug Fixes

* **coderabbit:** point the tests instruction at tests/, not the repo root ([dd7169d](https://github.com/chodeus/BeatsCheck/commit/dd7169d0b5de08f51ead5629dbcc269e39451b9d))
* **docker:** keep /app read-only and chown /config conditionally ([#253](https://github.com/chodeus/BeatsCheck/issues/253)) ([394fb79](https://github.com/chodeus/BeatsCheck/commit/394fb79607befaf141c8d80d645572becf5d3c90))
* **entrypoint:** stop touching /app and /config, and share one write probe ([#254](https://github.com/chodeus/BeatsCheck/issues/254)) ([570f99c](https://github.com/chodeus/BeatsCheck/commit/570f99c509a2db9f07f3db70344e90c88f9b1cce))

## [1.3.3](https://github.com/chodeus/BeatsCheck/compare/v1.3.2...v1.3.3) (2026-08-13)


### Bug Fixes

* re-verify corrupt verdicts before auto-delete and heal stale flags on clean rescan ([0168a43](https://github.com/chodeus/BeatsCheck/commit/0168a432f7e8a2e0fc57b277d43622a943042bc4))

## [1.3.2](https://github.com/chodeus/BeatsCheck/compare/v1.3.1...v1.3.2) (2026-08-08)


### Bug Fixes

* let Renovate see ffmpeg tags without a patch component ([#210](https://github.com/chodeus/BeatsCheck/issues/210)) ([37c8c52](https://github.com/chodeus/BeatsCheck/commit/37c8c52d00eb2cd723e2b32497d876b258f23041))
* move ffmpeg to n9.0 for the 8.1.2 advisory set ([9597705](https://github.com/chodeus/BeatsCheck/commit/959770504b9154c82962bd6bc9fb6d91d4740241))

## [1.3.1](https://github.com/chodeus/BeatsCheck/compare/v1.3.0...v1.3.1) (2026-07-09)


### Bug Fixes

* strengthen decode-check and ignore benign ID3 tag errors ([f267968](https://github.com/chodeus/BeatsCheck/commit/f267968609883bc1c2330b0a94f654ac25fc9409))

## [1.3.0](https://github.com/chodeus/BeatsCheck/compare/v1.2.0...v1.3.0) (2026-06-05)


### Features

* **docker:** add rootless --user support and cap-drop hardening guidance ([c9926a9](https://github.com/chodeus/BeatsCheck/commit/c9926a99b61d51dab45f67d635d0721f6f5a5793))
* ship FFmpeg 8.1.x from chodeus/ffmpeg-static ([8df59bd](https://github.com/chodeus/BeatsCheck/commit/8df59bd48aecb75a79c075428ba96743bebfa6e9))


### Documentation

* reference chodeus/ffmpeg-static as the bundled ffmpeg source ([1a1de77](https://github.com/chodeus/BeatsCheck/commit/1a1de77fa31186f7a9891b3f0611fa4e827f15ad))

## [1.2.0](https://github.com/chodeus/BeatsCheck/compare/v1.1.0...v1.2.0) (2026-04-19)


### Features

* add monotonic BUILD_NUMBER to docker image ([#32](https://github.com/chodeus/BeatsCheck/issues/32)) ([1e075ce](https://github.com/chodeus/BeatsCheck/commit/1e075ceb5639d2fd97421457b145bf16e803a856))
* background file-delete jobs, per-album Lidarr search report, dynamic version ([7ecf7e4](https://github.com/chodeus/BeatsCheck/commit/7ecf7e44d08328781ba62e4fd11a37524034e080))

## [1.1.0](https://github.com/chodeus/BeatsCheck/compare/v1.0.0...v1.1.0) (2026-04-19)


### Features

* **webui:** bulk album delete + Lidarr re-download completion tracking ([#20](https://github.com/chodeus/BeatsCheck/issues/20)) ([2e0c79a](https://github.com/chodeus/BeatsCheck/commit/2e0c79aaae82bd33211d6640a1a519a91afe4c33))

## 1.0.0 (2026-04-19)


### Features

* add favicon to WebUI browser tab ([3c11ada](https://github.com/chodeus/BeatsCheck/commit/3c11adacd41e0df0d70ab89aceed982f4afdb548))
* album view toggle, corrupt page improvements, config subtitle ([c95b6b8](https://github.com/chodeus/BeatsCheck/commit/c95b6b82856ebc545b058fec90dd0269ee7d3e7b))
* collapsible Lidarr info banner on corrupt files page ([1410036](https://github.com/chodeus/BeatsCheck/commit/14100367abb0115d7c88e7866fe8cfc4e46fffd4))
* interactive folder picker for scan and quarantine paths ([205358f](https://github.com/chodeus/BeatsCheck/commit/205358f928ab7d3543e31970350ab48e3e1fc062))
* path dropdown for scan location and quarantine folder ([726e3a3](https://github.com/chodeus/BeatsCheck/commit/726e3a3a1533c66ca63b04033b410787733bcbe9))
* production-ready WebUI with auth, security hardening, and accessibility ([a77c079](https://github.com/chodeus/BeatsCheck/commit/a77c07922f3fd8710d1de50d1b1b51282d8007a1))
* redesign corrupt page and config with workflow-oriented UX ([af47832](https://github.com/chodeus/BeatsCheck/commit/af47832c8f0603ad4fdac54913557fabeb490f08))
* write corrupt_details.json incrementally during scan ([5bb4e56](https://github.com/chodeus/BeatsCheck/commit/5bb4e56d30586260a14edd6056241d4a20c34c4e))


### Bug Fixes

* block deletes during scan, add scan-in-progress banner ([86b0f3a](https://github.com/chodeus/BeatsCheck/commit/86b0f3a6f0c7dc54beb131785de74facc7bc1701))
* cancel scan responsiveness, log coloring, UI improvements ([8f1c5a4](https://github.com/chodeus/BeatsCheck/commit/8f1c5a4be3b786cd6f5111be2bb3c12a0730be69))
* color the status dot icon instead of the status text on dashboard ([#5](https://github.com/chodeus/BeatsCheck/issues/5)) ([3ffa213](https://github.com/chodeus/BeatsCheck/commit/3ffa2133b13f3b04685c8599714f422ea45bff7f))
* config hot-reload, env sync, and Lidarr log safety ([1815eb2](https://github.com/chodeus/BeatsCheck/commit/1815eb2922dbb940a8027094aa9b3c2f7b98e6d2))
* delete processed.txt before writing rescan trigger to prevent race ([9e813c2](https://github.com/chodeus/BeatsCheck/commit/9e813c2ee818b0aafb6da7a5c2e78e952d57c8ef))
* early return on scan cancel to prevent misleading completion log ([1d12552](https://github.com/chodeus/BeatsCheck/commit/1d12552ef95ec58f199953509eaf4d106fe4888b))
* extract _post_scan_wait to reduce main() complexity below lint threshold ([fcd3815](https://github.com/chodeus/BeatsCheck/commit/fcd3815033e72a81ed3c4053f900b5102d5c671e))
* folder picker 403 error and add host path display ([36f5876](https://github.com/chodeus/BeatsCheck/commit/36f58763733a68d29221a56706020567228f66ce))
* graceful path validation instead of crashing container ([7e6c4e6](https://github.com/chodeus/BeatsCheck/commit/7e6c4e6196c7366b167c401fd3351a4300ec2d9e))
* harden Lidarr integration in scan flow ([0d412c0](https://github.com/chodeus/BeatsCheck/commit/0d412c0bd6ed94ed0816d3a9e731760a89f3b5bf))
* harden path containment checks and fix fresh-rescan race ([5a0e232](https://github.com/chodeus/BeatsCheck/commit/5a0e232628ef5a11595479c0e56f1a19d167cc84))
* iOS input zoom and blocklist status in info banner ([ac49b59](https://github.com/chodeus/BeatsCheck/commit/ac49b59d1883df458e3b091471af2b31eac6b115))
* log remaining in-progress files when scan is cancelled ([e8827a1](https://github.com/chodeus/BeatsCheck/commit/e8827a192babc5d8cc8356823f3823194ce5cc6a))
* music_dir not applied on rescan, improve scan UX ([9e3af6e](https://github.com/chodeus/BeatsCheck/commit/9e3af6ef8f58eceef2599b739713d69d8dc34b98))
* remove dead unfiltered Lidarr trackfile bulk fetch ([963986d](https://github.com/chodeus/BeatsCheck/commit/963986d5db07acc9ad4e048aac3eb42f78642832))
* remove MUSIC_DIR/OUTPUT_DIR from Dockerfile ENV ([691a935](https://github.com/chodeus/BeatsCheck/commit/691a935cd5abc33d0964868b967643f4d91439fa))
* remove redundant sys import that failed lint ([0bbe5a2](https://github.com/chodeus/BeatsCheck/commit/0bbe5a268c7521c409c115beeabf27da2abe103c))
* **repo-events:** update chodeus-ops path to .github/workflows/ ([7a391e8](https://github.com/chodeus/BeatsCheck/commit/7a391e84e3810b033858a2fc951d267d6b7c9558))
* resilient Lidarr delete with re-resolve, individual fallback, error reporting ([4a0a8e6](https://github.com/chodeus/BeatsCheck/commit/4a0a8e60d57f1c2a2c8a22f2b00ef12ecc22b28e))
* resolve Lidarr IDs inline during scan instead of blocking at end ([50a42fa](https://github.com/chodeus/BeatsCheck/commit/50a42fae4e74755554435da4804a0596ac69ca1e))
* revert host_data_path feature, keep 403 fix and editable input ([f2cca5f](https://github.com/chodeus/BeatsCheck/commit/f2cca5f22874f2ec49c458a436e6861373cac19c))
* scan order, cancel bug, live library size, status colors ([#4](https://github.com/chodeus/BeatsCheck/issues/4)) ([7d95110](https://github.com/chodeus/BeatsCheck/commit/7d95110e4e59f23623e93f69dd66da383d783a2e))
* select-all in album view, add Re-download Selected, sequential Lidarr deletes ([eb87ce7](https://github.com/chodeus/BeatsCheck/commit/eb87ce7cc4b75902c3a0a25edca15493bb42a7fd))
* set status to idle before finalization on "Nothing to do" path ([#7](https://github.com/chodeus/BeatsCheck/issues/7)) ([1bcd58a](https://github.com/chodeus/BeatsCheck/commit/1bcd58a77e7549a672759002280b3b64b7df15fa))
* skip Lidarr index build when there are no files to scan ([f7fcfb1](https://github.com/chodeus/BeatsCheck/commit/f7fcfb12450ba4ad6cd070c75793f8b4d09d1128))
* sort JSON output and improve Lidarr resolution logging ([b761a9c](https://github.com/chodeus/BeatsCheck/commit/b761a9cc1f3b0cf9ef43d166987d449d90957979))
* suppress CodeQL false positive for path injection in static file serving ([7409f7c](https://github.com/chodeus/BeatsCheck/commit/7409f7c829dffb6c50107356cc7319d97d67f579))
* swallow client-disconnect errors in JSON response writer ([#10](https://github.com/chodeus/BeatsCheck/issues/10)) ([e5e69ba](https://github.com/chodeus/BeatsCheck/commit/e5e69babeb09b71366a44089e3752ce81788a74e))
* update status to idle immediately after scan completes ([#6](https://github.com/chodeus/BeatsCheck/issues/6)) ([7907c5d](https://github.com/chodeus/BeatsCheck/commit/7907c5d8e3ddd9f238ca1067d5e2db4fbbe4cedf))
* use explicit 16px for input font-size to prevent iOS zoom ([d616aaa](https://github.com/chodeus/BeatsCheck/commit/d616aaa156a8b5891b66239671b8c6a6ed25a520))
* WebUI bugs — config labels, missing fields, layout, cancel scan ([1eaa348](https://github.com/chodeus/BeatsCheck/commit/1eaa3485499e1718f432d24e6732dd812e78d3c3))
* write all logger output to log file so WebUI logs match container logs ([65dd7de](https://github.com/chodeus/BeatsCheck/commit/65dd7de9535e5158340c5b8cfb217e4ac63376aa))


### Refactoring

* /music → /data mount, remove /corrupted volume ([bb72619](https://github.com/chodeus/BeatsCheck/commit/bb72619d08789e993b26276f666d5efdb3668327))
* reorganize repo into app/ and scripts/ directories ([dc53f02](https://github.com/chodeus/BeatsCheck/commit/dc53f022a2be5878416c01a40fe45563265102cc))
* simplify config parsing, fix CodeQL alerts, remove dead code ([f7dfc22](https://github.com/chodeus/BeatsCheck/commit/f7dfc22d1e2d310900874a22b7cecd76530092fe))
* simplify scan core, Lidarr resolver, WebUI polling, and auth ([d064fdd](https://github.com/chodeus/BeatsCheck/commit/d064fddb5dc25178a1ff4a0a0122f56add541a4c))


### Documentation

* simplify beatscheck.conf for non-technical users ([64c753b](https://github.com/chodeus/BeatsCheck/commit/64c753b82338476fbc40be3584e1359cb09b675f))
