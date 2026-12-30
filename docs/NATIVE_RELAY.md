# 单根接力的独立联调

这个候选保留编排器 `dev` 的图编译、影子对账和排空检查。只接入成员客户端、测试工具与测试用例。接力脚本使用固定的题面和证明。运行时不需要工作台以外的第二套任务系统。

## 复现基线

| 仓库 | 提交 |
| --- | --- |
| ProofMesh | `7ab4473ad1019fe9fa247e1d888b04f2d4d231dd` 合入接力分支 `c3c0f43922e84039654faa08ccb31bb654aab9b1` |
| proofmesh-web | [#302](https://github.com/ProofMesh-org/proofmesh-web/pull/302) 的 `d6d31b4cfd343e9371ec83f6e74479181acb828c` |
| ProofMesh-Edge-Verifier | `28e037e207be473d66c1d20f70c50f44004d5590` 加上 [62783aa 的 49 行测试](https://github.com/ProofMesh-org/ProofMesh-Edge-Verifier/commit/62783aa0b25bae251ea4aee6961c00bb5c68bf90) |
| proofmesh-orchestrator | 在 `898bb23b068711b34df223aaf7e5e7f29284f54a` 上取自 [接力样例](https://github.com/ProofMesh-org/proofmesh-orchestrator/commit/dece6cb7269cab66b19cd8e21ceacd6239f88b1a) 的成员客户端和测试 |

在四个仓库并排的隔离 Linux 环境，用非 root 账号运行。需要已委派 cgroup 的 systemd 用户会话、Rust/Cargo、Node 22、npm、Python 3.11 或以上、PostgreSQL 16、pg_virtualenv，以及一份单独的 Lean 4.36.0 工具链。请勿接入线上数据库、站点令牌或真实成员账户。

```bash
(cd ../proofmesh-web && npm ci)
python3 -B -m unittest discover -s tests -v
PMEV_TEST_LEAN="$HOME/lean-4.36.0-private" bash tests/integration/native_relay.sh \
  ../ProofMesh ../proofmesh-web ../ProofMesh-Edge-Verifier
```

两次提案的作者自审均须收到 HTTP 403 且 `error` 为 `self_review_forbidden`，再由另一人复核。错证应被拒绝。接手人恢复草稿后，分别验证旧持有人使用当前轮次、现持有人使用旧轮次。每次都要收到对应的明确拒绝，并核对节点仍由接手人持有、租约轮次不变。普通权限不足、工具报错或未知响应都会使测试失败。

工作台测试通过，接手人提交成功，两片叶子均为 `VERIFIED`、根题为 `PREFLIGHT_PASSED` 且指定 Rust 用例确实运行一项时，才记为固定样例通过。

本测试没有覆盖真人接棒、正式合入、旧版自动更新、跨物理机调度和生产切换。Web 在此处单独构建和测试，浏览器交互需要独立验收。
