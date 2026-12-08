# WSE 测试配置

共享默认配置保持36 Core，每Core 4 PE。`l25_c1_reuse_30core.json` 是 L25 原尺寸验收使用的独立模型：每reticle 30 Core，4 reticle共120 Core；每Core 100 MiB SRAM，预留256 KiB运行库空间，其余参数与默认模型一致。

配置是CMake构建输入，由 `SIMPLER_WSE_CONFIG_FILE` 显式选择，不在Worker运行期间修改。测试使用独立的构建缓存和库目录；不覆盖共享默认配置或默认运行库。PE运行库和CPU上下文来自当前checkout的标准构建，Host运行库按测试配置重新构建，实际路径和SHA256写入工作目录的 `profile.json`。

先在本地venv完成标准WSE构建，再从仓库根目录执行：

```bash
python -m tests.st.wse.build_profile \
  --config tests/st/wse/configs/l25_c1_reuse_30core.json \
  --build-root /tmp/wse-l25-30
```

此命令构建30核Host运行库，并实际验证Core0至29的内存窗口、Core30越界拒绝及末核读写。普通36核测试继续使用标准运行库。

迁移验证脚本也通过同一入口显式选择配置：

```bash
python -m tests.st.wse.build_profile \
  --config tests/st/wse/configs/l25_c1_reuse_30core.json \
  --build-root /tmp/wse-l25-30 \
  --run <工作目录>/l25_c1_reuse/run_layer.py -- \
  --through full --run-id fresh-30core-run
```

脚本在独立进程内使用选定运行库，自己的参数从 `--` 后传入。工作目录保留源码、真实输入与运行产物；不要把编译库或数据样本提交到此配置目录，也不要把历史捕获标成新分支验收。

仓库回归入口：

```bash
python -m pytest tests/st/wse/host_build_graph/test_hardware_profile.py \
  --platform wsesim --device 0 --max-parallel 1 --require-pto-isa
```
