创建三个节点的工作目录。
```
mkdir -p ~/dev/db/node1
mkdir -p ~/dev/db/node2
mkdir -p ~/dev/db/node3
```

复制 debug 进程和配置文件到工作目录。
```
cp debug config.example ~/dev/db/node1
cp debug config.example ~/dev/db/node2
cp debug config.example ~/dev/db/node3
```

修改不同节点的配置文件后执行：
```
debug -c config.example & 启动三个节点的 debug 进程
```

执行`test.sh`或者调用 http 提供的接口读写事务。
