# 检漏光电采集头的双量程触发与波形取证

fixtures/program.txt 保存现场规程或设备约定。fixtures/records.json 保存与之对应的合成设备记录。

## 交换约定

区间均为半开。hi 是高增益，lo 是低增益。hi 按 0—4095 计数，达到 max 为削顶并影响随后的 recovery 样本。lo 的 noise 内没有光强分辨力。slots 是环长，hold 配额以两路已占的总样本数为准，可同时锁不连续区间；设备可以先为尚未写入的部分保留位置。readDue 为触发后回读截止计数。samples 是模拟设备侧原始计数，已回读的区间由 read 报文给出。calibrationMaxResidual 为高增益等效计数残差上限。

## 读取资料

fixtures/wire.json 含两次 TCP 连接的分片，十六进制内容拼接后为 UTF-8 的换行分隔 JSON。测试只用回环地址重新传送字节。channel 标明记录种类，session 是来源局部键，record 为原记录。分片边界没有消息含义。

使用 Node.js 24.22.2 和标准库。运行 node --test 核对输入及回环通信，运行 node input.mjs 查看输入摘要。读取入口也接受同结构资料目录。manifest.json 保存现场规程和记录原件的 SHA-256。
