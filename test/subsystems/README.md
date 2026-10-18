# Optional subsystem tests

`onprem/` 保存仍有用途的 backend subsystem 測試與 fixture；已從正式 `backend/onprem/` 移出。只在調查對應功能時個別執行，不列入日常 regression。

日常驗收唯一入口：

```sh
python test/api_regression.py --output .tmp/api-regression-new
```

舊 N5／oracle／commissioning 與事故專用案例位於 `archive/legacy/tests/`。API suite 使用自己的 fixture，不依賴這些舊案例；本次整理沒有執行 subsystem 或 live 測試。
