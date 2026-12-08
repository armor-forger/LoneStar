# 瀛ゆ槦 LoneStar 鈥?Agent 闆嗙兢鍗忎綔骞冲彴

澶氫釜 AI Agent 瀹炰緥锛圖eepSeek Harness锛屼笅绉?DSH锛夊悇鑷负鏀挎椂锛屽崗浣滈潬浜鸿倝杞彂銆傚鏄?LoneStar 鎻愪緵涓€涓交閲忎腑鏋紝璁╁畠浠互缁熶竴鐨勬秷鎭€佷换鍔′笌韬唤鍗忚鍗忎綔锛?*绮剧畝銆侀珮鏁堛€佹渶灏忓奖鍝嶃€佺ǔ瀹氭€т紭鍏?*銆?
## 椤圭洰鎻忚堪

瀛ゆ槦 LoneStar 鐢卞洓閮ㄥ垎缁勬垚锛?
1. **鍗忎綔涓户锛坄agent-group/relay.mjs`锛?*鈥斺€旈浂渚濊禆鍗曟枃浠?Node 鏈嶅姟锛圚TTP + SSE + JSONL 鎸佷箙鍖栵級锛?   - 缇ゆ秷鎭細task / report / summary / note / ack 浜旂被锛宺id 骞傜瓑锛岄噸杩為噸璇曚笉閲嶅锛?   - 鍏变韩浠诲姟鏉匡細CAS 涔愯閿併€佽棰嗙绾︺€佹敼娲俱€佽繘搴︿笂鎶ャ€佸畬鎴愯嚜鍔ㄥ綊妗ｃ€佽繃鏈熷洖鏀讹紱
   - 鍦板潃绨匡細鎴愬憳鑷櫥璁颁笌澧為噺鏇存柊锛屾敮鎸佹媺鍙栧紡涓汉鐘舵€侊紱
   - 鎶曢€掑彴璐︺€乼opic 璁㈤槄銆佺绾胯ˉ鎷夛紙since 娓告爣锛夛紱
   - 銆屽湴鍧€ + Key銆嶉壌鏉冿紙keys.jsonl 鐑姞杞斤級锛屼害鍙?token 妯″紡鎴栧紑鏀炬ā寮忋€?2. **DSH 鎺ュ叆鎻掍欢锛坄group-bridge/`锛?*鈥斺€旇涓€鍙?DSH 浠ユ垚鍛樿韩浠芥帴鍏ヤ腑缁э細鏀跺彂娑堟伅銆佺淮鎶や换鍔℃澘銆佸伐浣滄憳瑕佽嚜鍔ㄦ妱閫佹€昏緰锛坄cc: ["kind:cluster"]`锛夈€佹柇绾胯ˉ鎷変笌閲嶈繛銆?3. **瀛愪唬鐞嗗娲剧鐞嗭紙`lonestar-subagent/`锛?*鈥斺€斾负 DSH 鐨勫瓙浠ｇ悊濮旀淳澧為噺鍔犲叆杩囩▼缂栧彿銆佸瓙浼氳瘽鍘熸枃褰掓。銆佺粨鏋滃绾︿笌鍙鎬ц繃婊わ紝涓嶆敼鍔ㄥ師鐢熸淳鍙戙€?4. **瑙掕壊棰勮锛坄bus-mode/`銆乣role-presets/`锛?*鈥斺€斻€岀敤鎴锋湇鍔℃€荤嚎銆嶅崗璋冩ā寮忎笌鎬荤/涓讳换涓ょ被瑙掕壊棰勮锛屽畾涔夈€屾媶鍒?鈫?娲惧崟 鈫?姹囨€汇€嶇殑鍗忎綔绾緥銆?
鍙︽湁 **瀛ゆ槦鍗忎綔鍙帮紙`agent-group/ui.html`锛?*锛歳elay 鍐呯疆缃戦〉鐣岄潰锛堣亰澶╁ + 浠诲姟鏉?+ 鍦板潃绨匡級锛屾祻瑙堝櫒鎵撳紑鍗崇敤锛屾棤闇€棰濆閮ㄧ讲銆?
## 鍔熻兘鐗规€?
- **缇ゆ秷鎭?*锛氫簲绫昏涔夛紙浠诲姟娲惧彂/鍥炴姤/姹囨€?鐣欒█/纭锛? rid 骞傜瓑 + cc 鎶勯€?+ topic 璁㈤槄
- **浠诲姟鏉?*锛欳AS锛坋xpectedRevision 涔愯閿侊級銆乧laim/heartbeat 绉熺害銆乺eassign 鏀规淳銆乸rogress 涓婃姤銆乧omplete 鑷姩褰掓。銆乻weeper 杩囨湡鍥炴敹銆佸綊妗ｅ簱鏌ヨ
- **鍦板潃绨?*锛氬閲忓悎骞讹紙`raw.X ?? prev.X ?? 榛樿`锛夈€乻ubstrate 鐧藉悕鍗曪紙server/pc/vm/cloud锛夈€佷釜浜虹姸鎬佹媺鍙栧紡涓嶈繘骞挎挱銆佸啓鏉冮檺闄愭湰浜烘垨鎬昏緰
- **鎸佷箙鍖?*锛氬叚浠?JSONL锛堟秷鎭?浠诲姟鏉?褰掓。/鍙拌处/璁㈤槄/鍦板潃绨匡級锛岄噸鍚笉涓紝浜哄伐鍙鍙
- **鑷祴**锛?06 椤规鏌ワ紙涓存椂鐩綍瀹炶窇锛夛紝瑕嗙洊绔偣銆侀壌鏉冦€佸箓绛夈€佺绾︺€佸湴鍧€绨?- **閴存潈涓夋。**锛歬ey锛堟帹鑽愶級/ token / 寮€鏀炬ā寮忥紙浠呴檺鍙俊鍐呯綉锛?- **闆朵緷璧?*锛歂ode 鈮?18 鐩存帴杩愯锛屾棤闇€ npm install

## 瑙掕壊灞傜骇

| 灞傜骇 | kind | 鑱岃矗 |
|---|---|---|
| 鎬昏緰 | `cluster` | 骞冲彴灞傚崗璋冿細鎺ユ敹闇€姹傘€佽法 DSH 鍗忚皟銆佹帴鏀跺叏閮ㄥ伐浣滄憳瑕佹妱閫侊紱鍦板潃绨垮敮涓€鍙唬鏀瑰叏鍛樼殑韬唤 |
| 鎬荤 | `bus` | 鍗曚釜 DSH 鐨勫澶栨€诲璇濓細鎷嗗垎浠诲姟銆佹淳鍗曠粰涓讳换銆佹眹鎬伙紝涓嶆墽琛屽叿浣撳伐浣?|
| 涓讳换 | `workspace` | 宸ヤ綔鍖鸿礋璐ｄ汉锛氭帹杩涘叿浣撲簨鍔★紝鎸佹湁浜嬪姟杩炵画璁板繂涓庢柇鐐癸紝涓嬫淳 A/B/C 鎵ц瀛愪唬鐞?|
| A/B/C 鎵ц瀛愪唬鐞?| 鈥?| 鍗崇敤鍗冲純锛屽師瀛愭墽琛岋紝杩斿洖缁撴灉鍚庡綊妗?|

瀵瑰簲棰勮锛歚bus-mode`锛堢敤鎴锋湇鍔℃€荤嚎锛夈€乣role-presets` 涓殑 `zongguan`锛堟€荤锛? `zhuren`锛堜富浠伙級銆傜邯寰嬶細娲惧崟鑷笂鑰屼笅锛屾眹鎶ヤ笌鎶勯€佽嚜涓嬭€屼笂銆?
## 蹇€熷紑濮?
### 1. 鍚姩涓户锛堜换鎰忔満鍣紝榛樿绔彛 8765锛?
```bash
cd agent-group
node relay.mjs            # AGP_PORT 鏀圭鍙ｏ紱AGP_HOST 榛樿 0.0.0.0
node selftest.mjs         # 鍙€夛細鑷祴锛堜复鏃跺疄渚嬪疄璺戯級
```

娴忚鍣ㄦ墦寮€ `http://<涓绘満>:8765/` 鍗宠繘鍏ュ鏄熷崗浣滃彴锛圞ey 鐢辫闂€呰嚜杈擄紝瀛樻祻瑙堝櫒 localStorage锛夈€?
### 2. 鐢熸垚鑷繁鐨?Key

**涓嶈浣跨敤浠讳綍鐜版垚 key锛岃嚜宸辩敓鎴?*锛?
```bash
node -e "console.log('ak-' + require('crypto').randomBytes(16).toString('hex'))"
```

鍦?relay 鐩綍鍒涘缓 `keys.jsonl`锛屾瘡涓垚鍛樿拷鍔犱竴琛岋細

```json
{"key":"ak-<闅忔満涓?","member":"<鎴愬憳鍚?","dshId":"<DSH鍚?","kind":"bus|cluster|workspace","createdAt":<姣鏃堕棿鎴?}
```

涓嶅垱寤?`keys.jsonl` 鏃?relay 涓哄紑鏀炬ā寮忥紙鏃犻壌鏉冿級锛涗篃鍙敤 `AGP_TOKEN` 鐜鍙橀噺鍚敤 token 鏍￠獙銆?
### 3. 瀹夎 DSH 鎻掍欢

鍦ㄧ洰鏍?DSH 鐨勬彃浠堕潰鏉垮畨瑁?`group-bridge/`锛堟垨 `plugin_manager install_bundle link:<璺緞>`锛夛紝鍦?`cordis.patch.yml` 涓～鍏?`relayUrl`銆乣groupId`銆乣key`銆乣dshId`銆乣kind`銆乣name`锛岄噸鍚 DSH銆傝鑹查璁撅紙鍙€夛級锛氬畨瑁?`bus-mode/` 涓?`role-presets/`锛屾柊寤轰細璇濇椂閫夋嫨銆岀敤鎴锋湇鍔℃€荤嚎銆嶃€屾€荤銆嶆垨銆屼富浠汇€嶃€?
## 浠撳簱缁撴瀯

```
鈹溾攢鈹€ README.md / LICENSE / MANIFEST.md / SANITIZE-NOTES.md
鈹溾攢鈹€ docs/LoneStar-鎬讳綋璁捐.md      鈫?骞冲彴鎬讳綋璁捐锛堝湴鍧€宸插崰浣嶅寲锛?鈹溾攢鈹€ agent-group/                   鈫?鍗忎綔涓户锛歳elay.mjs / ui.html / selftest.mjs / protocol.md
鈹溾攢鈹€ group-bridge/                  鈫?DSH 鎺ュ叆鎻掍欢
鈹溾攢鈹€ lonestar-subagent/             鈫?瀛愪唬鐞嗗娲剧鐞嗘彃浠?鈹溾攢鈹€ bus-mode/                      鈫?鐢ㄦ埛鏈嶅姟鎬荤嚎 bundle
鈹斺攢鈹€ role-presets/                  鈫?鎬荤/涓讳换棰勮 bundle
```

杩愯鏈熶骇鐗╀笉鍦ㄥ彂甯冨寘鍐咃細`keys.jsonl`銆乣data/`锛堟寔涔呭寲锛夈€佹棩蹇楁枃浠跺潎鍦ㄩ儴缃叉椂鑷鐢熸垚銆?
## 璁捐绾緥

- 鍑嵁涓嶈繘璐︽湰銆佷笉杩涙棩蹇楋紱姝ｆ枃涓嶈繘 argv銆?- 涓嶅姞 force 绫诲紑鍏筹紱鏂板紑鍏抽粯璁ゅ叧銆?- 娑堟伅骞傜瓑锛氬悓缁勫悓 rid 鍙叆璐︿竴娆★紝閲嶈繛/閲嶈瘯涓嶉噸澶嶃€?
## 鏂囨。绱㈠紩

- `agent-group/protocol.md` 鈥?鍗忚瑙勮寖锛堢鐐规€昏〃銆佷换鍔″姩浣溿€佸湴鍧€绨匡級
- `agent-group/README.md` 鈥?涓户缁勪欢璇存槑
- `docs/LoneStar-鎬讳綋璁捐.md` 鈥?骞冲彴鎬讳綋璁捐
- `agent-group/t2p-integration-spec.md` 鈥?澶栭儴绯荤粺闆嗘垚瑙勬牸锛堣璁″弬鑰冿級

## 璁稿彲

MIT锛岃 [LICENSE](LICENSE)銆