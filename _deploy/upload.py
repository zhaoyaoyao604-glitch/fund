# -*- coding: utf-8 -*-
"""把本机改动同步到云服务器，并重启后端。双击「更新云服务器.bat」运行。

只同步代码与页面；cards.db（账本）与 push.json（推送配置）云端单独维护，从不覆盖。
比对 MD5，只上传有变化的文件；server/main.py 变了才重启 fund.service（纯 html 不用）。
"""
import hashlib
import json
import sys
from pathlib import Path

import paramiko

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent  # f:\fund
CFG = json.loads((HERE / "deploy.json").read_text(encoding="utf-8"))

FILES = [
    "server/main.py",
    "server/hk_decode.js",
    "server/toast.ps1",
    "web/index.html",
    "web/fanshou.html",
    "web/agent.html",
    "web/agent-bg.jpg",
]


def md5_local(p):
    h = hashlib.md5()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def run(cli, cmd, timeout=90):
    _si, so, se = cli.exec_command(cmd, timeout=timeout)
    out = so.read().decode("utf-8", "replace").strip()
    err = se.read().decode("utf-8", "replace").strip()
    return out, err


def main():
    remote = CFG["remote"].rstrip("/")
    svc = CFG["service"]
    cli = paramiko.SSHClient()
    cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    print("连接 %s:%s ..." % (CFG["host"], CFG["port"]))
    cli.connect(CFG["host"], port=CFG["port"], username=CFG["user"],
                password=CFG["password"], timeout=20)

    out, _ = run(cli, "cd %s && md5sum %s" % (remote, " ".join(FILES)))
    remote_md5 = {}
    for line in out.splitlines():
        p = line.split()
        if len(p) == 2:
            remote_md5[p[1]] = p[0]

    changed, missing = [], []
    for rel in FILES:
        lp = ROOT / rel.replace("/", "\\")
        if not lp.exists():
            missing.append(rel)
            continue
        if md5_local(lp) != remote_md5.get(rel):
            changed.append(rel)

    if missing:
        print("本机缺少（跳过）：" + "、".join(missing))
    if not changed:
        print("已是最新，无需上传。")
        cli.close()
        return

    print("待上传 %d 个：%s" % (len(changed), "、".join(changed)))
    sftp = cli.open_sftp()
    for rel in changed:
        lp = ROOT / rel.replace("/", "\\")
        sftp.put(str(lp), "%s/%s" % (remote, rel))
        print("  上传 %s" % rel)
    sftp.close()

    if "server/main.py" in changed:
        # 云端现由 supervisor 托管（fund.service 已 disable），启停一律用 supervisorctl；
        # 旧 systemctl 留着只会报 unit not found，故先探 supervisorctl 再回落 systemctl
        print("后端代码有变化，重启 %s ..." % svc)
        out, err = run(cli, "supervisorctl restart %s && sleep 4 && supervisorctl status %s" % (svc, svc))
        if "no such" in (out + err).lower():
            out, err = run(cli, "systemctl restart %s && sleep 4 && systemctl is-active %s" % (svc, svc))
        print((out or err).strip())
        out, err = run(cli, "curl -s -m 6 http://127.0.0.1:8000/api/health")
        print("健康检查：" + (out or err))
    else:
        print("只改了页面，无需重启（浏览器刷新即可）。")
    cli.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("失败：%s: %s" % (type(e).__name__, e))
        sys.exit(1)
