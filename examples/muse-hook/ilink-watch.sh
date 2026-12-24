#!/usr/bin/env bash
# iLink 微信分身：长轮询收消息（hook 版）
# 每一轮脚本运行 = 一次 getupdates 长轮询（服务端 hold 最多 35s，有消息立刻返回）。
# 有新消息 -> 写入 pending 队列并 wake，由 worker agent 生成回复；
# 无消息/出错 -> silent。
# Hybrid 模式（`ilink.py daemon` 常驻时）：daemon 接管长轮询和落盘，
# 本脚本每轮只干唤醒 worker、告警、自检（见“共享驱动锁 + hybrid 模式”
# 一节）；daemon 死了（锁空闲）本轮自动接管拉消息。
# poll 是两段式的：ilink.py poll 只拉取、不推进游标不记去重 ID；本脚本把
# 批次原子落盘 pending 之后才调 ilink.py commit 提交。任何一步崩溃，
# 消息都会在下一轮被重新拉到——宁可重复，绝不丢失。
# 告警闭环（alert-state.json 状态机）：
#   - token 过期：首次立即 wake 报一次，之后每小时复报一次（payload 带 repeat/hours）
#   - 轮询连续失败：满 10 分钟才报（防抖动误报），之后每小时复报一次
#   - 恢复：曾告警过的异常恢复正常后 wake 一次 recovered（报好不只报坏）；
#     短暂抖动未告警的静默清除状态
#   - worker 卡住：processing 超 10 分钟被回收时记 stuck 起点，积压超 10 分钟
#     随 pending 的 wake 带 stuck_alert（每小时至多一次）
# 可靠性补强：
#   - 单实例锁（flock）：重叠触发时后到的实例安静退出，防两个实例在
#     查队列→poll→落盘→commit→唤醒全程互相覆盖
#   - pending 损坏隔离：队列文件不可解析时改名 .corrupt-<epoch> 保留
#     现场并在日志打 PENDING_CORRUPT 标记，绝不当成空队列覆盖或静默卡死
#   - commit 待提交账本：commit 前先把 payload 原子落盘到
#     ilink-commit-pending.json，成功才删；失败时下一轮开头先补交，
#     补交成功前不 poll——commit 失败只是延迟，不与重拉交叠出重复处理
# 存活心跳（2026-10-25）：
#   - 每轮拿锁成功后 touch ilink-heartbeat；安静轮次不写 poll.log，
#     唯独心跳能证明 hook 活着，供 ilink.py watchdog 看门
set -euo pipefail
# M-04: everything this script writes (pending batches carrying
# message text + context_token, commit staging) must land 0600 like
# the daemon's _atomic_write files, not 0644 under a default umask.
umask 077
# L-05: the hook runtime is sourced code — refuse to run when its
# location is unset (set -u would otherwise abort with a cryptic
# error) or unreadable. Ownership/world-writability is checked too,
# but only warns: in some deployments the runtime is owned by
# another trusted user, and refusing there would break a working
# bridge — the unset/unreadable cases are the hard failures.
if [ -z "${HATCH_HOOK_RUNTIME:-}" ]; then
  echo "ilink-watch: HATCH_HOOK_RUNTIME is not set; refusing to run without the hook runtime" >&2
  exit 1
fi
if [ ! -r "$HATCH_HOOK_RUNTIME" ]; then
  echo "ilink-watch: HATCH_HOOK_RUNTIME=$HATCH_HOOK_RUNTIME is not readable" >&2
  exit 1
fi
_runtime_owner=$(stat -c %U "$HATCH_HOOK_RUNTIME" 2>/dev/null || echo "")
_runtime_mode=$(stat -c %a "$HATCH_HOOK_RUNTIME" 2>/dev/null || echo "")
if [ -n "$_runtime_owner" ] && [ "$_runtime_owner" != "$(id -un 2>/dev/null || echo "")" ] && [ "$_runtime_owner" != "root" ]; then
  echo "ilink-watch: WARNING: HATCH_HOOK_RUNTIME is owned by $_runtime_owner, not the current user or root" >&2
fi
# Group/world-writable (write bits outside the owner digit): anyone
# who can write the runtime can inject code into this script.
if [ -n "$_runtime_mode" ] && [ $((8#$_runtime_mode & 8#022)) -ne 0 ]; then
  echo "ilink-watch: WARNING: HATCH_HOOK_RUNTIME is group/world-writable (mode $_runtime_mode)" >&2
fi
source "$HATCH_HOOK_RUNTIME"

# Paths are parameterized for this public example. In production these point
# at the bridge's data dir and the hook state dir.
BRIDGE=${ILINK_DATA_DIR:-$HOME/wechat-ilink-data}
# Canonical name/default match `ilink.py health` (ILINK_HOOK_STATE_DIR,
# ~/hooks/state) — the two MUST agree or health inspects an empty dir.
# ILINK_HOOK_STATE is the legacy name, still honored as an alias.
STATE_DIR=${ILINK_HOOK_STATE_DIR:-${ILINK_HOOK_STATE:-$HOME/hooks/state}}
mkdir -p "$STATE_DIR"
# NOW 必须在驱动锁检查之前赋值：hybrid 分支用它算 daemon 心跳年龄。
NOW=$(date +%s)
# 单实例锁：用 fd 持有 flock 到脚本结束（不要用 flock 命令包裹子命令，
# 那样会漏掉段落）。拿不到锁 = 已有实例在跑，安静退出即可，不是错误。
exec 9>"$STATE_DIR/ilink-watch.lock"
if ! flock -n 9; then
  exit 0
fi
# 共享驱动锁 + hybrid 模式（daemon/hook 分工，不只靠文档）：
# daemon 常驻时一直持有 $STATE_DIR/ilink-driver.lock。旧行为是 hook
# 拿不到锁就整轮安静退出；hybrid 下 hook 不退出，只是不再拉消息——
# 唤醒 worker、告警、自检仍归 hook（daemon 唤不起 agent，也没有主
# 聊天的告警通道）。分工由 daemon 心跳判定：
#   - 锁被占 + daemon 心跳新鲜（<60 秒）= daemon 活着：跳过拉消息，
#     只干唤醒/告警/自检（daemon_alert_sync 读 daemon 的状态文件）。
#   - 锁被占 + 心跳过期 = daemon 卡住了（还活着但不轮询）：绝不接管
#     拉消息（它在途的一轮可能还在提交），只每小时告警一次。
#   - 锁空闲 = daemon 死了：本轮接管拉消息（老路），systemd 会在
#     约 5 秒内拉起 daemon。
# daemon 的启动门禁只有锁（它启动时 hook 心跳必然新鲜，旧的
# “hook 心跳新鲜就拒绝启动”门禁在 hybrid 下会永远拦住 daemon）。
# 两把锁分工不同：ilink-watch.lock 防 hook 自己重叠，
# ilink-driver.lock 防 hook 与 daemon 互抢。驱动锁用追加模式打开、
# 永不截断（fix4 H-09）：`>` 会每轮重置锁文件的 mtime，而 mtime
# 是无心跳文件时判断锁持有起点的唯一依据。
exec 8>>"$STATE_DIR/ilink-driver.lock"
DAEMON_ALIVE=0
DAEMON_WEDGED=0
DAEMON_HB_AGE=-1
if ! flock -n 8; then
  dhb="$STATE_DIR/ilink-daemon-heartbeat"
  if [ -f "$dhb" ]; then
    DAEMON_HB_AGE=$((NOW - $(stat -c %Y "$dhb" 2>/dev/null || echo 0)))
    if [ "$DAEMON_HB_AGE" -lt 60 ]; then
      DAEMON_ALIVE=1
    else
      DAEMON_WEDGED=1
    fi
  else
    # 锁被占但还没有心跳文件：daemon 可能刚启动（它拿到锁时先重打
    # 锁文件 mtime、首轮 poll 之前就 touch 心跳）。锁文件自身的
    # mtime 就是锁持有起点（fix4 H-09）：持有超过 120 秒仍无心跳
    # 即按 wedged 处理并告警；旧代码无条件按“刚启动”处理，心跳
    # 写失败的 daemon 会被永远当成活着，消息无限积压也不告警。
    lock_mtime=$(stat -c %Y "$STATE_DIR/ilink-driver.lock" 2>/dev/null || echo 0)
    DAEMON_HB_AGE=$((NOW - lock_mtime))
    if [ "$DAEMON_HB_AGE" -gt 120 ]; then
      DAEMON_WEDGED=1
    else
      DAEMON_ALIVE=1
    fi
  fi
fi
# 存活心跳：每轮都 touch，看门狗凭它判断 hook 是不是还在跑。
touch "$STATE_DIR/ilink-heartbeat"
PENDING=$STATE_DIR/ilink-pending.json
PROC=$STATE_DIR/ilink-processing.json
WARM=$STATE_DIR/ilink-warm.json
COMMIT_PENDING=$STATE_DIR/ilink-commit-pending.json
RESCAN=$BRIDGE/rescan_notified
POLLLOG=$BRIDGE/poll.log
ALERT=$BRIDGE/alert-state.json
LEDGER_CORRUPT=$BRIDGE/ledger_corrupt.json
DRY=${HATCH_HOOK_DRY_RUN:-0}

now() { date '+%Y-%m-%d %H:%M:%S'; }

# 带时间戳的一行日志进 poll.log（脚本平时落痕的地方；dry-run 不写）
log_line() {
  [ "$DRY" = "1" ] && return 0
  echo "[$(now)] $1" >> "$POLLLOG"
  trim_poll_log
}

# poll.log 上限：health 只读最后一行，但脚本只追加从不截断，文件会
# 无限增长。每次写日志后只保留最近 500 行（安静轮次不写日志，所以
# 截断本身很廉价；单实例锁保证截断时没有别的实例在写）。
trim_poll_log() {
  [ "$DRY" = "1" ] && return 0
  [ -f "$POLLLOG" ] || return 0
  local n
  n=$(wc -l < "$POLLLOG" 2>/dev/null || echo 0)
  if [ "$n" -gt 500 ] 2>/dev/null; then
    tail -n 500 "$POLLLOG" > "$POLLLOG.trim.$$" && mv "$POLLLOG.trim.$$" "$POLLLOG"
  fi
}

# 队列文件三态计数：空/不存在 -> 0；合法队列（对象 + .msgs 数组）-> 条数；
# 损坏或结构不对 -> 立即隔离改名保留现场、日志打 PENDING_CORRUPT
# 标记、本轮按 0 处理。绝不把损坏文件当成空队列：当 0 条会被上层
# 覆盖（丢消息）或误判成"队列已空"而静默卡死。
queue_count() {
  local path=$1 n iso
  [ -s "$path" ] || { echo 0; return; }
  # Strict shape check, not just "parses as JSON": a file like
  # {"msgs": "invalid"} parses fine but is not a queue. Counting it
  # as 0 used to send the script down the silent "pending file empty"
  # branch forever (the pending branch never reaches poll), a quiet
  # total stall. Anything misshapen quarantines like corrupt input.
  if ! jq -e 'type == "object" and (.msgs | type == "array")' "$path" >/dev/null 2>&1; then
    # $$ in the name: two quarantines in the same second must not
    # clobber each other (epoch seconds alone collide).
    iso="$path.corrupt-$(date +%s)-$$"
    if mv "$path" "$iso" 2>/dev/null; then
      log_line "PENDING_CORRUPT: $path unparseable, quarantined as $iso"
      log "PENDING_CORRUPT: quarantined $path as $iso"
      # Fix4 M-22: remember the quarantine so a later round wakes
      # once about it (see the pending_corrupt check after the
      # stale-recovery block) — a quarantined batch never re-fetches,
      # so silence here would be a silent loss.
      if [ "$(astate pending_corrupt_since)" -eq 0 ]; then
        aset pending_corrupt_since "$NOW"
      fi
    fi
    echo 0
    return
  fi
  n=$(jq '[.msgs[]?] | length' "$path" 2>/dev/null || echo 0)
  echo "${n:-0}"
}

# commit 待提交账本补交：上一轮 commit 失败时 payload 留在
# ilink-commit-pending.json。本轮 poll 之前先补交：成功删账本、继续；
# 失败打 COMMIT_RETRY_FAILED 并返回非 0，本轮跳过 poll（旧批次未提交
# 前拉新批次会交叠）。账本本身损坏则隔离丢弃并明确打标记——payload
# 丢了游标就停在原地，下轮 poll 会把这批消息原样重拉，不丢消息。
flush_commit_pending() {
  [ -f "$COMMIT_PENDING" ] || return 0
  [ "$DRY" = "1" ] && return 0
  local payload iso
  if ! jq -e 'type == "object"' "$COMMIT_PENDING" >/dev/null 2>&1; then
    iso="$COMMIT_PENDING.corrupt-$(date +%s)"
    mv "$COMMIT_PENDING" "$iso" 2>/dev/null || rm -f "$COMMIT_PENDING"
    log_line "COMMIT_PENDING_CORRUPT: $COMMIT_PENDING unparseable, quarantined as $iso; its batch will be re-fetched"
    log "COMMIT_PENDING_CORRUPT: quarantined $COMMIT_PENDING as $iso"
    return 0
  fi
  payload=$(jq -c '.' "$COMMIT_PENDING")
  if printf '%s' "$payload" | python3 "${ILINK_CLIENT:-$BRIDGE/ilink.py}" commit >/dev/null 2>&1; then
    rm -f "$COMMIT_PENDING"
    log "retried pending commit OK"
    return 0
  fi
  log_line "COMMIT_RETRY_FAILED: $COMMIT_PENDING still uncommitted, poll skipped this round"
  log "commit retry failed, poll skipped this round"
  return 1
}

# 热态守候：worker 回复后不退出、由 ilink-warm-wait.sh 维护 ilink-warm.json
# 标记（心跳 + 总时长上限）。心跳新鲜（<=45s）且未过总上限时，说明已有一个
# 上下文就绪的 worker 在盯着队列——本脚本只管落盘/点亮输入，不再重复 wake；
# 标记过期即视为 worker 已死，自动恢复正常 wake（自愈）。
warm_alive() {
  [ -f "$WARM" ] || return 1
  local hb until_n now2
  now2=$(date +%s)
  hb=$(jq -r '.heartbeat // 0' "$WARM" 2>/dev/null || echo 0)
  until_n=$(jq -r '.until // 0' "$WARM" 2>/dev/null || echo 0)
  case "$hb" in ''|*[!0-9]*) return 1 ;; esac
  case "$until_n" in ''|*[!0-9]*) return 1 ;; esac
  [ $((now2 - hb)) -le 45 ] && [ "$until_n" -gt "$now2" ]
}

# 冷启动突发去重：worker 认领 processing 后在回复生成期间会周期性 touch 续租；
# mtime < 90s 说明已有活跃 worker 正在处理，新的 pending 留给它在发送前复查或
# 进入 warm 后接手，不再重复 wake 第二个 worker。超过 90s（例如已崩溃）返回假，
# 不影响后续 wake 或崩溃回收。
proc_active() {
  [ -s "$PROC" ] || return 1
  local now2 pm
  now2=$(date +%s)
  pm=$(stat -c %Y "$PROC" 2>/dev/null || echo 0)
  case "$pm" in ''|*[!0-9]*) return 1 ;; esac
  [ "$pm" -gt 0 ] && [ $((now2 - pm)) -lt 90 ]
}

# Hybrid 告警同步：daemon 活着时，拉消息和 token/轮询状态都在 daemon
# 那边，本函数只按 daemon 每轮写的状态文件（ilink-daemon-status.json）
# 跑同一套告警状态机（过期首报+每小时复报、轮询失败满 10 分钟才报+
# 每小时复报、恢复报平安）。状态文件缺失或损坏 = daemon 刚启动，
# 静默跳过（daemon 心跳新鲜才是活着的信号，状态文件不是）。注意
# wake() 一调用就退出脚本，所以本函数每轮最多唤醒一次。
daemon_alert_sync() {
  local st poll_status
  # Fix4 L-15: resample NOW here — this function can run minutes
  # after script start (long poll + fetch-media), and the alert
  # throttle math must use the current time, not the start-of-round
  # sample. The local shadows the global only inside this function.
  local NOW
  NOW=$(date +%s)
  st="$STATE_DIR/ilink-daemon-status.json"
  [ -f "$st" ] || return 0
  poll_status=$(jq -r '.poll // empty' "$st" 2>/dev/null || true)
  [ -n "$poll_status" ] || return 0
  # Fix4 M-17: never act on a stale status file — a leftover
  # token_expired from hours ago must not re-alert after the token
  # recovered, and a stale ok must not mask a real fault. Over
  # 120 seconds old counts as unknown: skip silently.
  st_ts=$(jq -r '.ts // 0' "$st" 2>/dev/null || echo 0)
  case "$st_ts" in ''|*[!0-9]*) st_ts=0 ;; esac
  if [ "$st_ts" -gt 0 ] && [ $((NOW - st_ts)) -gt 120 ]; then
    silent "daemon status stale, ignoring"
    return 0
  fi
  case "$poll_status" in
    expired|token_expired|no_token)
      # Daemon writes token_expired (see ilink.py _daemon_write_status);
      # expired is the legacy value the old poll path used. Both wake.
      # 与老路 poll 分支的过期处理同一阈值：首次立即报，之后每小时复报
      exp_since=$(astate exp_since)
      exp_last=$(astate exp_last)
      if [ "$exp_since" -eq 0 ]; then
        aset exp_since "$NOW"
        aset exp_last "$NOW"
        if [ "$DRY" != "1" ]; then
          touch "$RESCAN"
          wake "token_expired" "{}"
        else
          silent "dry-run: would set expiry state and wake token_expired"
        fi
      elif [ $((NOW - exp_last)) -ge 3600 ]; then
        aset exp_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "token_expired" "{\"repeat\":true,\"hours\":$(( (NOW - exp_since) / 3600 ))}"
        else
          silent "dry-run: would repeat token_expired alert"
        fi
      else
        silent "token expired, repeat alert throttled"
      fi
      ;;
    poll_error)
      err_since=$(astate err_since)
      if [ "$err_since" -eq 0 ]; then
        aset err_since "$NOW"
        err_since=$NOW
      fi
      err_last=$(astate err_last)
      err_dur=$((NOW - err_since))
      if [ "$err_dur" -ge 600 ] && { [ "$err_last" -eq 0 ] || [ $((NOW - err_last)) -ge 3600 ]; }; then
        aset err_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "poll_failing" "{\"minutes\":$((err_dur / 60))}"
        else
          silent "dry-run: would wake poll_failing"
        fi
      else
        silent "poll error"
      fi
      ;;
    commit_error)
      # daemon 提交游标失败：消息已落盘但游标推不动，新消息暂时收不到。
      # 与 token_expired 同一节奏：首次立即告警，之后每小时复报；
      # 恢复后在 ok 分支报平安（kind=commit_error）。
      commit_since=$(astate commit_since)
      commit_last=$(astate commit_last)
      if [ "$commit_since" -eq 0 ]; then
        aset commit_since "$NOW"
        aset commit_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "commit_failing" "{\"minutes\":0}"
        else
          silent "dry-run: would wake commit_failing"
        fi
      elif [ $((NOW - commit_last)) -ge 3600 ]; then
        aset commit_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "commit_failing" "{\"minutes\":$(( (NOW - commit_since) / 60 ))}"
        else
          silent "dry-run: would repeat commit_failing alert"
        fi
      else
        silent "commit error, repeat alert throttled"
      fi
      ;;
    owner_config_error)
      # owner.json 损坏：不是网络抖动，立即告警，之后每小时复报；
      # 恢复后在 ok 分支报平安（kind=owner_config_error）。游标
      # 未推进，消息会在文件修好后重拉，不丢。
      owner_since=$(astate owner_since)
      owner_last=$(astate owner_last)
      if [ "$owner_since" -eq 0 ]; then
        aset owner_since "$NOW"
        aset owner_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "owner_config_failing" "{\"minutes\":0}"
        else
          silent "dry-run: would wake owner_config_failing"
        fi
      elif [ $((NOW - owner_last)) -ge 3600 ]; then
        aset owner_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "owner_config_failing" "{\"minutes\":$(( (NOW - owner_since) / 60 ))}"
        else
          silent "dry-run: would repeat owner_config_failing alert"
        fi
      else
        silent "owner config error, repeat alert throttled"
      fi
      ;;
    seen_corrupt)
      # seen_ids.json 损坏：poll 已 fail-closed，游标未推进，立即告警，
      # 之后每小时复报；恢复后在 ok 分支报平安（kind=seen_corrupt）。
      seen_since=$(astate seen_corrupt_since)
      seen_last=$(astate seen_corrupt_last)
      if [ "$seen_since" -eq 0 ]; then
        aset seen_corrupt_since "$NOW"
        aset seen_corrupt_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "seen_corrupt_failing" "{\"minutes\":0}"
        else
          silent "dry-run: would wake seen_corrupt_failing"
        fi
      elif [ $((NOW - seen_last)) -ge 3600 ]; then
        aset seen_corrupt_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "seen_corrupt_failing" "{\"minutes\":$(( (NOW - seen_since) / 60 ))}"
        else
          silent "dry-run: would repeat seen_corrupt_failing alert"
        fi
      else
        silent "seen corrupt error, repeat alert throttled"
      fi
      ;;
    pending_corrupt)
      # Fix4 M-22: the daemon quarantined a damaged pending queue —
      # that batch is lost unless an operator recovers it (its cursor
      # was already committed at landing). Wake immediately, hourly
      # repeats; the batch file stays quarantined on disk. The
      # recovered announcement is deliberately NOT sent from the ok
      # branch: the corrupt file is still there until an operator
      # deals with it, so "recovered" would be a lie.
      pc_since=$(astate pending_corrupt_since)
      pc_last=$(astate pending_corrupt_last)
      if [ "$pc_since" -eq 0 ]; then
        aset pending_corrupt_since "$NOW"
        aset pending_corrupt_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "pending_corrupt" "{}"
        else
          silent "dry-run: would wake pending_corrupt"
        fi
      elif [ $((NOW - pc_last)) -ge 3600 ]; then
        aset pending_corrupt_last "$NOW"
        if [ "$DRY" != "1" ]; then
          wake "pending_corrupt" "{\"repeat\":true,\"minutes\":$(( (NOW - pc_since) / 60 ))}"
        else
          silent "dry-run: would repeat pending_corrupt alert"
        fi
      else
        silent "pending corrupt, repeat alert throttled"
      fi
      ;;
    ok)
      # daemon 之前卡住报过 daemon_stale，现在又正常轮询了：先报平安，
      # token/轮询的恢复记账留到下一轮（wake 一调用就退出）。
      if [ "$(astate daemon_stale_last)" -gt 0 ]; then
        aset daemon_stale_last 0
        if [ "$DRY" != "1" ]; then
          wake "daemon_recovered" "{}"
        else
          silent "dry-run: would wake daemon_recovered"
        fi
      fi
      # 恢复记账：曾告警过的异常恢复了要报平安（与老路同一规则）
      recovered=""
      exp_since=$(astate exp_since)
      err_since=$(astate err_since)
      if [ ! -f "$PROC" ] && [ "$(astate stuck_since)" -gt 0 ]; then
        aset stuck_since 0
        aset stuck_last 0
      fi
      if [ "$exp_since" -gt 0 ]; then
        recovered="{\"kind\":\"token\",\"minutes\":$(( (NOW - exp_since) / 60 ))}"
        aset exp_since 0
        aset exp_last 0
        if [ "$DRY" != "1" ]; then rm -f "$RESCAN"; fi
      elif [ "$err_since" -gt 0 ]; then
        if [ "$(astate err_last)" -gt 0 ]; then
          recovered="{\"kind\":\"poll_error\",\"minutes\":$(( (NOW - err_since) / 60 ))}"
        fi
        aset err_since 0
        aset err_last 0
      elif [ "$(astate commit_since)" -gt 0 ]; then
        if [ "$(astate commit_last)" -gt 0 ]; then
          recovered="{\"kind\":\"commit_error\",\"minutes\":$(( (NOW - $(astate commit_since)) / 60 ))}"
        fi
        aset commit_since 0
        aset commit_last 0
      elif [ "$(astate owner_since)" -gt 0 ]; then
        if [ "$(astate owner_last)" -gt 0 ]; then
          recovered="{\"kind\":\"owner_config_error\",\"minutes\":$(( (NOW - $(astate owner_since)) / 60 ))}"
        fi
        aset owner_since 0
        aset owner_last 0
      elif [ "$(astate seen_corrupt_since)" -gt 0 ]; then
        if [ "$(astate seen_corrupt_last)" -gt 0 ]; then
          recovered="{\"kind\":\"seen_corrupt\",\"minutes\":$(( (NOW - $(astate seen_corrupt_since)) / 60 ))}"
        fi
        aset seen_corrupt_since 0
        aset seen_corrupt_last 0
      fi
      if [ -n "$recovered" ]; then
        if [ "$DRY" != "1" ]; then
          wake "recovered" "$recovered"
        else
          silent "dry-run: would wake recovered"
        fi
      else
        silent "daemon ok"
      fi
      ;;
    *)
      # token_stale / waiting / starting / stopped：静默（-14 退避、
      # 队列等待中都不是告警；stopped 表示 daemon 已退出——锁空闲时
      # 本分支根本不会走到，走到这里说明锁还被占着，等下一轮）。
      # commit_error / owner_config_error / seen_corrupt 有自己的分支，绝不进这里。
      silent "daemon status $poll_status"
      ;;
  esac
}

# 告警状态读写（jq，原子写；dry-run 不写状态，保持纯净）
astate() { jq -r ".$1 // 0" "$ALERT" 2>/dev/null || echo 0; }
aset() {
  [ "$DRY" = "1" ] && return 0
  local tmp="$ALERT.tmp.$$"
  if [ -f "$ALERT" ]; then
    jq --argjson v "$2" ".$1 = \$v" "$ALERT" > "$tmp" 2>/dev/null || echo '{}' > "$tmp"
  else
    jq -n --argjson v "$2" "{\"$1\": \$v}" > "$tmp" 2>/dev/null || echo '{}' > "$tmp"
  fi
  mv "$tmp" "$ALERT" 2>/dev/null || true
}

# 更新提醒：每小时最多跑一次 version-check --notify（后台跑，不阻塞
# 消息处理；未订阅时它只打印 NO_SUBSCRIBERS，不发任何消息）
vc_last=$(astate vc_last)
case "$vc_last" in ''|*[!0-9]*) vc_last=0 ;; esac
if [ "$vc_last" -eq 0 ] || [ $((NOW - vc_last)) -ge 3600 ]; then
  aset vc_last "$NOW"
  if [ "$DRY" != "1" ]; then
    (python3 "${ILINK_CLIENT:-$BRIDGE/ilink.py}" version-check --notify >/dev/null 2>&1 &) || true
  else
    silent "dry-run: would run version-check --notify"
  fi
fi

# 崩溃恢复：上一个 worker 超过 10 分钟没处理完，把消息退回 pending
# 崩溃恢复：上一个 worker 超过 10 分钟没处理完，把消息退回 pending
# 注意：必须用 -cmin（inode 变更时间）而非 -mmin（内容修改时间）：
# worker 用 mv 认领队列时 mtime 保留为消息落盘时间，若消息在 pending 里
# 积压超过 10 分钟，认领瞬间就会被误判过期、打回 pending 形成乒乓循环。
# mv 会刷新 ctime，ctime 才是真正的“被认领时间”。
# 待处理队列里还有批次时不回收：先处理排队中的（它更新），卡住的下一轮再说。
# 否则 mv 会覆盖掉尚未处理的新批次——覆盖即永久丢失。
NOW=$(date +%s)  # fix4 L-15: fresh sample — recovery math must not
# use the start-of-round NOW after the version-check block above.
pending_msgs=$(queue_count "$PENDING")
if [ -f "$PROC" ] && [ "${pending_msgs:-0}" -eq 0 ] && [ -n "$(find "$PROC" -cmin +10 2>/dev/null || true)" ]; then
  # Fix4 H-08: recycle only while holding the driver lock. If the
  # daemon holds it, it may be landing a fresh batch into pending
  # right now; recycling here could race its landing and lose the
  # recycled batch. flock -n on fd 8 succeeds when we already own
  # the lock and fails when the daemon does.
  # Fix4 M-21: a processing file touched within the last 60s is a
  # live worker renewing its lease, not a dead one — do not recycle
  # it. (touch refreshes ctime too, so ctime alone cannot tell a
  # live-but-slow worker from a dead one.)
  proc_mtime=$(stat -c %Y "$PROC" 2>/dev/null || echo 0)
  if flock -n 8 && [ $((NOW - proc_mtime)) -ge 60 ]; then
    mv "$PROC" "$PENDING"
    log "recovered stale processing file to pending"
    # 卡住计时：能被回收说明这一轮处理至少已卡了 10 分钟，起点回拨 600 秒
    if [ "$(astate stuck_since)" -eq 0 ]; then
      aset stuck_since $((NOW - 600))
    fi
  else
    log "stale processing file not recycled (driver lock held or touched recently)"
  fi
fi

# Hybrid 模式崩溃恢复交接：daemon 持有驱动锁期间负责回收陈旧 processing，
# 并写下 ilink-stuck-recycled 时间戳，交由本脚本（alert-state.json 唯一写者）
# 记入 stuck_since 以便在唤醒时带出 stuck_alert。
if [ -f "$STATE_DIR/ilink-stuck-recycled" ]; then
  recycled_since=$(cat "$STATE_DIR/ilink-stuck-recycled" 2>/dev/null || echo "")
  case "$recycled_since" in ''|*[!0-9]*) recycled_since=$((NOW - 600)) ;; esac
  if [ "$(astate stuck_since)" -eq 0 ]; then
    aset stuck_since "$recycled_since"
  fi
  if [ "$DRY" != "1" ]; then
    rm -f "$STATE_DIR/ilink-stuck-recycled"
  fi
fi

# Fix4 M-22 (hook-side quarantine): a quarantined pending file means
# a batch is gone unless an operator recovers it. Wake once about it
# (hourly repeats) — but never in the round that quarantined it: that
# round still has a poll+commit to finish, and a wake would exit the
# script first. The 60-second grace below is that guard (rounds run
# ~5s apart). When no corrupt files remain, clear the state.
if ls "$STATE_DIR"/ilink-pending.json.corrupt-* >/dev/null 2>&1; then
  pc_since=$(astate pending_corrupt_since)
  pc_last=$(astate pending_corrupt_last)
  if [ "$pc_since" -eq 0 ]; then
    aset pending_corrupt_since "$NOW"
  elif { [ "$pc_last" -eq 0 ] || [ $((NOW - pc_last)) -ge 3600 ]; } \
       && [ $((NOW - pc_since)) -ge 60 ]; then
    aset pending_corrupt_last "$NOW"
    if [ "$DRY" != "1" ]; then
      wake "pending_corrupt" "{}"
    else
      silent "dry-run: would wake pending_corrupt"
    fi
  fi
elif [ "$(astate pending_corrupt_since)" -gt 0 ]; then
  aset pending_corrupt_since 0
  aset pending_corrupt_last 0
fi

# 发送账本损坏告警闭环：ilink.py 在 send_ledger.json 不可解析时写下
# ledger_corrupt.json，待账本重新正常加载后自动清除。首次发现立即告警，
# 之后每小时复报（节流期间继续往下跑，不阻断正常消息拉取/唤醒）；文件
# 清除且队列为空时补发 recovered（不抢占待处理用户消息）。
if [ -f "$LEDGER_CORRUPT" ]; then
  lc_since=$(astate ledger_corrupt_since)
  lc_last=$(astate ledger_corrupt_last)
  if [ "$lc_since" -eq 0 ]; then
    aset ledger_corrupt_since "$NOW"
    aset ledger_corrupt_last "$NOW"
    if [ "$DRY" != "1" ]; then
      wake "ledger_corrupt" "{}"
    else
      silent "dry-run: would wake ledger_corrupt"
    fi
  elif [ $((NOW - lc_last)) -ge 3600 ]; then
    aset ledger_corrupt_last "$NOW"
    if [ "$DRY" != "1" ]; then
      wake "ledger_corrupt" "{\"repeat\":true,\"minutes\":$(( (NOW - lc_since) / 60 ))}"
    else
      silent "dry-run: would repeat ledger_corrupt alert"
    fi
  fi
elif [ "$(astate ledger_corrupt_since)" -gt 0 ]; then
  if [ ! -s "$PENDING" ] || [ "$(queue_count "$PENDING")" -eq 0 ]; then
    lc_since=$(astate ledger_corrupt_since)
    lc_last=$(astate ledger_corrupt_last)
    aset ledger_corrupt_since 0
    aset ledger_corrupt_last 0
    if [ "$lc_last" -gt 0 ]; then
      if [ "$DRY" != "1" ]; then
        wake "recovered" "{\"kind\":\"ledger_corrupt\",\"minutes\":$(( (NOW - lc_since) / 60 ))}"
      else
        silent "dry-run: would wake recovered ledger_corrupt"
      fi
    fi
  fi
fi

# 有未处理的消息（上一轮拉到、agent 还没吃完）：直接 wake，不再拉新的
if [ -s "$PENDING" ]; then
  cnt=$(queue_count "$PENDING")
  if [ "$cnt" -gt 0 ] 2>/dev/null; then
    log "pending $cnt messages waiting"
    # Leftover batches also light the typing indicator immediately (owner only)
    owner=$(jq -r '.owner_id // empty' "$BRIDGE/owner.json" 2>/dev/null || true)
    sender=$(jq -r '.msgs[0].from_user_id // empty' "$PENDING" 2>/dev/null || true)
    if [ -n "$owner" ] && [ "$sender" = "$owner" ]; then
      python3 "${ILINK_CLIENT:-$BRIDGE/ilink.py}" typing "$sender" start >/dev/null 2>&1 || true
    fi
    if [ "$DRY" != "1" ]; then
      python3 "${ILINK_CLIENT:-$BRIDGE/ilink.py}" fetch-media >>"$POLLLOG" 2>&1 || log "fetch-media failed (see poll log)"
    fi
    if warm_alive; then
      log "warm worker on duty, $cnt pending left to it"
      silent "warm worker on duty"
    elif proc_active; then
      log "worker actively processing, $cnt pending left to it"
      silent "worker actively processing"
    else
      # 卡住告警：积压起点距今 >=10 分钟且距上次告警 >=1 小时，随 wake 带出
      # 放在 else 分支内：warm_alive / proc_active 抑制唤醒时不消耗 1 小时节流窗口
      extra=""
      stuck_since=$(astate stuck_since)
      stuck_last=$(astate stuck_last)
      if [ "$stuck_since" -gt 0 ] && [ $((NOW - stuck_since)) -ge 600 ] \
         && [ $((NOW - stuck_last)) -ge 3600 ]; then
        aset stuck_last "$NOW"
        extra=",\"stuck_alert\":true,\"stuck_minutes\":$(( (NOW - stuck_since) / 60 ))"
      fi
      wake "pending_wechat_messages" "{\"count\":$cnt,\"pending_file\":\"$PENDING\"$extra}"
    fi
  else
    silent "pending file empty"
  fi
  # 分支已结束（wake/silent 为最后调用）
elif [ "$DAEMON_ALIVE" = "1" ]; then
  # Hybrid：daemon 活着，拉消息归它；本轮只按 daemon 的状态文件同步告警。
  # commit 待提交账本不动——daemon 自己每轮开头补交，hook 在这里碰它
  # 会和 daemon 的补交撞车（commit 虽幂等，但归属必须唯一）。
  daemon_alert_sync
elif [ "$DAEMON_WEDGED" = "1" ]; then
  # daemon 占着锁但心跳过期：卡住了，不是死了。绝不接管拉消息（它在途
  # 的一轮可能还在提交，接管会交叠）；只每小时告警一次，等它自己恢复
  # 或 systemd 拉起新的。
  NOW=$(date +%s)  # fix4 L-15: fresh sample for the throttle math
  wedged_last=$(astate daemon_stale_last)
  if [ $((NOW - wedged_last)) -ge 3600 ]; then
    aset daemon_stale_last "$NOW"
    if [ "$DRY" != "1" ]; then
      wake "daemon_stale" "{\"minutes\":$((DAEMON_HB_AGE / 60))}"
    else
      silent "dry-run: would wake daemon_stale"
    fi
  else
    silent "daemon heartbeat stale, alert throttled"
  fi
elif ! flush_commit_pending; then
  # 上一轮的 commit 还没补交成功：本轮不 poll，避免新批次与未提交的
  # 旧批次交叠（补交成功后旧批次的游标才推进，届时正常拉新消息）
  silent "commit retry pending, poll skipped"
else
  # 长轮询一轮（服务端 hold 住最多 35s）。timeout 120 封顶：poll 本身
  # 是纯拉取（不推进游标、不记去重），超时只是本轮无结果、下轮重拉，
  # 但能防止病态媒体批次把队列拖住数十分钟（单实例锁会让后续轮次
  # 安静退出，队列实际停滞）。
  out=$(timeout 120 python3 "${ILINK_CLIENT:-$BRIDGE/ilink.py}" poll 2>/dev/null || true)
  NOW=$(date +%s)  # fix4 L-15: the poll above can take 35s+ and the
  # fetch-media after it minutes — every alert timestamp below must
  # use the current time, not the start-of-round sample.

  if [[ "$out" == TOKEN_STALE* ]]; then
    # -14 退避窗口内：token 可能自愈，不告警、不记 poll 故障，下轮再看
    silent "token stale, backoff in progress"
  elif [[ "$out" == NO_TOKEN* ]] || [[ "$out" == TOKEN_EXPIRED* ]]; then
    exp_since=$(astate exp_since)
    exp_last=$(astate exp_last)
    if [ "$exp_since" -eq 0 ]; then
      # 首次过期：立即报一次（rescan_notified 标记保留作兼容，成功轮询时清除）
      aset exp_since "$NOW"
      aset exp_last "$NOW"
      if [ "$DRY" != "1" ]; then
        touch "$RESCAN"
        wake "token_expired" "{}"
      else
        silent "dry-run: would set expiry state and wake token_expired"
      fi
    elif [ $((NOW - exp_last)) -ge 3600 ]; then
      # 长时间未恢复：每小时复报一次
      aset exp_last "$NOW"
      if [ "$DRY" != "1" ]; then
        wake "token_expired" "{\"repeat\":true,\"hours\":$(( (NOW - exp_since) / 3600 ))}"
      else
        silent "dry-run: would repeat token_expired alert"
      fi
    else
      silent "token expired, repeat alert throttled"
    fi
  elif [[ "$out" == OWNER_CONFIG_ERROR* ]]; then
    # owner.json 损坏：不是网络抖动，立即告警（每小时复报）；游标
    # 未推进，消息会在文件修好后重拉，不丢。
    owner_since=$(astate owner_since)
    owner_last=$(astate owner_last)
    if [ "$owner_since" -eq 0 ]; then
      aset owner_since "$NOW"
      aset owner_last "$NOW"
      if [ "$DRY" != "1" ]; then
        wake "owner_config_failing" "{\"minutes\":0}"
      else
        silent "dry-run: would wake owner_config_failing"
      fi
    elif [ $((NOW - owner_last)) -ge 3600 ]; then
      aset owner_last "$NOW"
      if [ "$DRY" != "1" ]; then
        wake "owner_config_failing" "{\"minutes\":$(( (NOW - owner_since) / 60 ))}"
      else
        silent "dry-run: would repeat owner_config_failing alert"
      fi
    else
      silent "owner config error, repeat alert throttled"
    fi
  elif [[ "$out" == SEEN_CORRUPT* ]]; then
    # seen_ids.json 损坏：poll 已 fail-closed，游标未推进，立即告警（每小时复报）。
    seen_since=$(astate seen_corrupt_since)
    seen_last=$(astate seen_corrupt_last)
    if [ "$seen_since" -eq 0 ]; then
      aset seen_corrupt_since "$NOW"
      aset seen_corrupt_last "$NOW"
      if [ "$DRY" != "1" ]; then
        wake "seen_corrupt_failing" "{\"minutes\":0}"
      else
        silent "dry-run: would wake seen_corrupt_failing"
      fi
    elif [ $((NOW - seen_last)) -ge 3600 ]; then
      aset seen_corrupt_last "$NOW"
      if [ "$DRY" != "1" ]; then
        wake "seen_corrupt_failing" "{\"minutes\":$(( (NOW - seen_since) / 60 ))}"
      else
        silent "dry-run: would repeat seen_corrupt_failing alert"
      fi
    else
      silent "seen corrupt error, repeat alert throttled"
    fi
  elif [[ "$out" == POLL_ERROR* ]] || ! printf '%s' "$out" | jq -e 'type == "object" and has("msgs")' >/dev/null 2>&1; then
    # POLL_ERROR，或 poll 进程硬崩溃（空输出/非法 JSON/缺 msgs 字段）。
    # 崩溃若不进本分支，会被误判成"没有新消息"、故障永远不告警。
    if [ "$DRY" != "1" ]; then
      echo "[$(now)] $(printf '%s' "${out:-POLL_CRASH:empty-or-invalid-output}" | head -c 200)" >> "$POLLLOG"
      trim_poll_log
    fi
    err_since=$(astate err_since)
    if [ "$err_since" -eq 0 ]; then
      aset err_since "$NOW"
      err_since=$NOW
    fi
    err_last=$(astate err_last)
    err_dur=$((NOW - err_since))
    if [ "$err_dur" -ge 600 ] && { [ "$err_last" -eq 0 ] || [ $((NOW - err_last)) -ge 3600 ]; }; then
      # 连续失败满 10 分钟才报（抖动通常几分钟内自愈），之后每小时复报
      aset err_last "$NOW"
      if [ "$DRY" != "1" ]; then
        wake "poll_failing" "{\"minutes\":$((err_dur / 60))}"
      else
        silent "dry-run: would wake poll_failing"
      fi
    else
      silent "poll error"
    fi
  else
    # 轮询成功：先做恢复记账（曾告警过的异常恢复了要报平安）
    recovered=""
    exp_since=$(astate exp_since)
    err_since=$(astate err_since)
    # 卡住事件收尾：队列已排空（无 pending 才进本分支）且无人处理中，清状态
    if [ ! -f "$PROC" ] && [ "$(astate stuck_since)" -gt 0 ]; then
      aset stuck_since 0
      aset stuck_last 0
    fi
    if [ "$exp_since" -gt 0 ]; then
      recovered="{\"kind\":\"token\",\"minutes\":$(( (NOW - exp_since) / 60 ))}"
      aset exp_since 0
      aset exp_last 0
      if [ "$DRY" != "1" ]; then rm -f "$RESCAN"; fi
    elif [ "$err_since" -gt 0 ]; then
      if [ "$(astate err_last)" -gt 0 ]; then
        recovered="{\"kind\":\"poll_error\",\"minutes\":$(( (NOW - err_since) / 60 ))}"
      fi
      aset err_since 0
      aset err_last 0
    elif [ "$(astate owner_since)" -gt 0 ]; then
      if [ "$(astate owner_last)" -gt 0 ]; then
        recovered="{\"kind\":\"owner_config_error\",\"minutes\":$(( (NOW - $(astate owner_since)) / 60 ))}"
      fi
      aset owner_since 0
      aset owner_last 0
    elif [ "$(astate seen_corrupt_since)" -gt 0 ]; then
      if [ "$(astate seen_corrupt_last)" -gt 0 ]; then
        recovered="{\"kind\":\"seen_corrupt\",\"minutes\":$(( (NOW - $(astate seen_corrupt_since)) / 60 ))}"
      fi
      aset seen_corrupt_since 0
      aset seen_corrupt_last 0
    fi
    cnt=$(printf '%s' "$out" | jq '[.msgs[]?] | length' 2>/dev/null || echo 0)
    commit_json=$(printf '%s' "$out" | jq -c '.commit // empty' 2>/dev/null || true)
    # 提交本轮 poll（推进游标 + 记 seen）：只能在批次可靠落盘之后调用。
    # payload 先原子落盘成待提交账本再调 commit、成功才删账本：进程在
    # 前后任一步崩溃，账本都还在，下轮开头先补交（见 flush_commit_pending）。
    # 失败不中断本轮（批次已在队列里、worker 照常处理），COMMIT_FAILED
    # 记入 poll.log 并注明账本位置——失败只是延迟，不与重拉交叠。
    do_commit() {
      if [ "$DRY" != "1" ] && [ -n "$commit_json" ]; then
        local ctmp="$COMMIT_PENDING.tmp.$$"
        # Fix4 L-12: fsync the staging file before the rename (and
        # the state dir after it), like ilink.py's _atomic_write —
        # a power cut mid-write used to lose the payload and force a
        # re-fetch of the whole batch.
        printf '%s' "$commit_json" > "$ctmp" && sync "$ctmp" 2>/dev/null || true
        mv "$ctmp" "$COMMIT_PENDING" && sync "$STATE_DIR" 2>/dev/null || true
        if printf '%s' "$commit_json" | python3 "${ILINK_CLIENT:-$BRIDGE/ilink.py}" commit >/dev/null 2>&1; then
          rm -f "$COMMIT_PENDING"
        else
          echo "[$(now)] COMMIT_FAILED: payload kept in $COMMIT_PENDING, retried next round" >> "$POLLLOG"
          trim_poll_log
        fi
      fi
    }
    if [ "${cnt:-0}" -gt 0 ] 2>/dev/null; then
      if [ "$DRY" = "1" ]; then
        # dry 不落盘、不提交：消息留给正式轮询去拉，避免重复入队
        silent "dry-run: $cnt messages fetched, left uncommitted for live poll"
      else
        # 原子写入 pending（只写 msgs，保持队列文件既有格式）
        tmp="$PENDING.tmp.$$"
        printf '%s' "$out" | jq -c '{msgs}' > "$tmp"
        mv "$tmp" "$PENDING"
        log "received $cnt messages"
        # Light the "typing..." indicator the moment the batch lands (owner
        # only) instead of waiting for the worker agent to boot — the worker's
        # own typing start then just acts as a keep-alive refresh.
        owner=$(jq -r '.owner_id // empty' "$BRIDGE/owner.json" 2>/dev/null || true)
        sender=$(printf '%s' "$out" | jq -r '.msgs[0].from_user_id // empty' 2>/dev/null || true)
        if [ -n "$owner" ] && [ "$sender" = "$owner" ]; then
          python3 "${ILINK_CLIENT:-$BRIDGE/ilink.py}" typing "$sender" start >/dev/null 2>&1 || true
        fi
        do_commit
        # Media downloads run after landing + commit, never inside poll
        # (review 2026-12-10, P1): fetch-media patches the batch in
        # place (pending -> ready/failed) so the worker never sees an
        # ambiguous "no media" entry. Best-effort; a failure leaves
        # the explicit pending/failed status for the worker.
        if [ "$DRY" != "1" ]; then
          python3 "${ILINK_CLIENT:-$BRIDGE/ilink.py}" fetch-media >>"$POLLLOG" 2>&1 || log "fetch-media failed (see poll log)"
        fi
        rec_extra=""
        if [ -n "$recovered" ]; then rec_extra=",\"recovered\":$recovered"; fi
        if [ -z "$recovered" ] && warm_alive; then
          # 守候中的 worker 会在数秒内自己认领；带 recovered 时照常 wake，
          # 免得恢复通知被吞掉（双 worker 靠 mv 原子认领仲裁，不重复处理）
          log "warm worker on duty, batch left to it"
          silent "warm worker on duty"
        elif [ -z "$recovered" ] && proc_active; then
          log "worker actively processing, batch left to it"
          silent "worker actively processing"
        else
          wake "new_wechat_messages" "{\"count\":$cnt,\"pending_file\":\"$PENDING\"$rec_extra}"
        fi
      fi
    elif [ -n "$recovered" ]; then
      do_commit
      if [ "$DRY" != "1" ]; then
        wake "recovered" "$recovered"
      else
        silent "dry-run: would wake recovered"
      fi
    else
      do_commit
      silent "no new messages"
    fi
  fi
fi
