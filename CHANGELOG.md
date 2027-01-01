# Changelog

## [1.2.0](https://github.com/bradsjm/bambu-mqtt-proxy/compare/v1.1.1...v1.2.0) (2027-01-01)


### Features

* add offline Preact printer wall and Focus simulator ([605d108](https://github.com/bradsjm/bambu-mqtt-proxy/commit/605d1080b82cd1b3a90464c5b35eb6c4fc911e1c))
* connect the printer wall pilot to live cameras, status and controls ([6b2a7c0](https://github.com/bradsjm/bambu-mqtt-proxy/commit/6b2a7c0acfabd794b9c939770823eb833d62f88a))
* redesign the pilot printer wall with AMS racks and live trends ([bf6e41e](https://github.com/bradsjm/bambu-mqtt-proxy/commit/bf6e41e5bfcddcb61d80ff53d7eca3e898565874))
* replace the camera wall with the redesigned wall ([768d5f9](https://github.com/bradsjm/bambu-mqtt-proxy/commit/768d5f93623b874088ff07e078ad70ae4604c9d7))


### Bug Fixes

* align external spools and improve wall readings and duration labels ([303360c](https://github.com/bradsjm/bambu-mqtt-proxy/commit/303360c11724fdd8395ec127abed8105a4e90e19))
* drop the time left after an over-temperature stop on a paused print ([8fb2f44](https://github.com/bradsjm/bambu-mqtt-proxy/commit/8fb2f441575e8a1f451be92403db2df779b17ba4))
* keep Stop print out of reach of a double tap and polish the wall ([6d1cae1](https://github.com/bradsjm/bambu-mqtt-proxy/commit/6d1cae1cba7468113a4429871f27f69e5da5126e))

## [1.1.1](https://github.com/bradsjm/bambu-mqtt-proxy/compare/v1.1.0...v1.1.1) (2026-12-29)


### Bug Fixes

* **deps:** update weekly dependencies ([#7](https://github.com/bradsjm/bambu-mqtt-proxy/issues/7)) ([4790c03](https://github.com/bradsjm/bambu-mqtt-proxy/commit/4790c0307f1563525fbcaa96dae0c0878eef2572))

## [1.1.0](https://github.com/bradsjm/bambu-mqtt-proxy/compare/v1.0.0...v1.1.0) (2026-12-27)


### Features

* add first-layer vision check with guarded pause ([fe3b643](https://github.com/bradsjm/bambu-mqtt-proxy/commit/fe3b6430ae3dadf7b613154991fc17604e5cced5))
* automate GitHub releases and versioned Docker images ([#4](https://github.com/bradsjm/bambu-mqtt-proxy/issues/4)) ([c626ba8](https://github.com/bradsjm/bambu-mqtt-proxy/commit/c626ba871c266ed02c2e60f1c35b4f71cb107db4))
* configurable minimum image clarity; consistent plate-check wording ([332a2f9](https://github.com/bradsjm/bambu-mqtt-proxy/commit/332a2f9f517a3f7f5826fdeef68cbe39ea00e310))
* first-layer completion entry with photo notification ([2eeea31](https://github.com/bradsjm/bambu-mqtt-proxy/commit/2eeea314d96ca03aa1d31876fe79608a10ecf000))
* module contract for optional capabilities ([1d721f6](https://github.com/bradsjm/bambu-mqtt-proxy/commit/1d721f6246db615eb9374e6661f6fc5bd267c3ee))
* one shared new-print rule; detection resets at PREPARE; full debug trail ([da6f2eb](https://github.com/bradsjm/bambu-mqtt-proxy/commit/da6f2eb0176f90a2acf1afe03fdf5325444a6e0b))
* optional Panda Breath chamber temperature over read-only WebSocket ([6e19b94](https://github.com/bradsjm/bambu-mqtt-proxy/commit/6e19b94011bfa9a0d8661c3fd5471712206ddef6))
* optional per-printer downstream alias ([b52925f](https://github.com/bradsjm/bambu-mqtt-proxy/commit/b52925f6193e012b15e0f5d513ae61972c97418b))
* optional Pushover print notifications ([3c28299](https://github.com/bradsjm/bambu-mqtt-proxy/commit/3c28299975cd584e767a545ac45d65f605e7d61a))
* over-temperature safety stop with Panda PWR power-off and Pushover emergency alert ([76fc544](https://github.com/bradsjm/bambu-mqtt-proxy/commit/76fc54400ce2e3433e5fbb2045e996f6c1f76421))
* Panda Breath panel and chamber warming badge ([eabd573](https://github.com/bradsjm/bambu-mqtt-proxy/commit/eabd573dfec9f9682614119d323b03c82c632d03))
* Panda Breath state in MCP state.modules.pandabreath ([1783360](https://github.com/bradsjm/bambu-mqtt-proxy/commit/1783360a6d169e35ab30e83b08f2a30ce021b7cf))
* pandapwr module reports Panda PWR power draw in watts ([ea454e4](https://github.com/bradsjm/bambu-mqtt-proxy/commit/ea454e407c9a2df65796f6627003d46109e13b6e))
* platecheck module stops prints that start on an occupied build plate ([03564c3](https://github.com/bradsjm/bambu-mqtt-proxy/commit/03564c33b1bdf511d036efac131b07e2b4873b5d))
* second plate check after homing; fix review findings ([9e16272](https://github.com/bradsjm/bambu-mqtt-proxy/commit/9e16272b993776b9424ff32323ee28f0721efdfc))
* trust printer-reported state across telemetry, modules, activity, and wall ([10acd96](https://github.com/bradsjm/bambu-mqtt-proxy/commit/10acd9692514a8216ad7a38511ec58572f223072))


### Bug Fixes

* fetch each job's 3MF once ([909de6a](https://github.com/bradsjm/bambu-mqtt-proxy/commit/909de6aa4f74bf9f2f1ce6519f3617f266fc5289))
* first Panda PWR reading at start; re-exec keeps the process name ([1d3bb8f](https://github.com/bradsjm/bambu-mqtt-proxy/commit/1d3bb8f2958126569c32be057c9f4821461d7bfb))
* log printer reports at debug for the capture tool; correct stale comments ([8c33cd4](https://github.com/bradsjm/bambu-mqtt-proxy/commit/8c33cd47d2eb16dfa854b04cf6a6f74655b0b924))
* log successful 3MF retrievals at debug ([13c3131](https://github.com/bradsjm/bambu-mqtt-proxy/commit/13c3131bd2e4986136da67f9dd850e9c3e8e7bcc))
* log the operation id on first-layer check activity ([44c92f1](https://github.com/bradsjm/bambu-mqtt-proxy/commit/44c92f14060f342b162e8c8745a6112db489cb92))
* one upstream transport per attempt, session-owned interests, safe persistence ([4713c35](https://github.com/bradsjm/bambu-mqtt-proxy/commit/4713c359d182712db16f2f9dbbe1b8bd42c5a9b8))
* parse AMS tray_exist_bits as hex ([71d6bdb](https://github.com/bradsjm/bambu-mqtt-proxy/commit/71d6bdb7cbcae4cb7a23934e6c5454cc34929ffa))
* report the real Gadget failure cause; no recovered/interrupted flapping ([438ac7f](https://github.com/bradsjm/bambu-mqtt-proxy/commit/438ac7f46b1eecbbe721f72a60f87d57f510f417))
* run plate check at PREPARE, reset findings per print, select sliced 3MF plate ([f392975](https://github.com/bradsjm/bambu-mqtt-proxy/commit/f392975761aab49c7630ef6f73280b7cf1b6fda2))
