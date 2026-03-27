### 生成所有共现图书对
```plaintext
/home/gr11/BookPair.jar /user/root/FinalExp/FinalExp1/dataset/ratings.csv /user/gr11/FinalExp/task2_parta
```

### partA：生成所有共现图书对
生成bookPair的主要流程分为两个MapReduce作业：

1. 第一个作业（job1）：
- Mapper：读取`ratings.csv`输入数据，提取`user_id`和`book_id`

- Reducer：对每个用户的所有书籍ID进行排序，生成所有可能的书籍对(`book1,book2`)，并统计每对出现的次数（局部计数）


2. 第二个作业（job2）：
- Mapper：读取job1的输出（book对及其局部计数）

- Reducer：汇总相同book对的所有局部计数，得到全局计数


最终输出是每对书籍及其共同出现的总次数。

#### 优化工作
##### 可能遇到的问题  
如果每遇到一个书籍对就直接输出 `(book_pair, 1)`，会产生大量中间数据，导致Mapper 和 Reducer 之间需要传输大量键值对，影响性能。且Reducer 需要合并大量 `1`，计算效率低。  

如果对每个`book_pair`都存储到内存中在最后输出，由于`book_pair`数巨大，会轻易耗尽内存。


##### 优化思路  
1. 在内存中暂存计数：Reducer 维护一个 `HashMap`，记录书籍对的局部出现次数，而不是每次遇到就输出 `1`。  
2. 批量写入：设置一个计数阈值（本实验使用 100 万），当缓存的数据量达到阈值时，批量写入磁盘并清空缓存，避免内存占用过高。  
3. 确保数据完整性：在 Reducer 结束时，通过 `cleanup()` 方法将剩余的计数写入磁盘，防止数据丢失。  

##### 优化效果  
1. 减少了 I/O 开销：聚合后的计数减少了中间数据的传输和磁盘写入次数。  

2. 降低了 Reducer 计算负担：相同书籍对的计数在内存中合并，Reducer 只需处理汇总后的部分结果。  

3. 内存可控：通过阈值限制缓存大小，避免因数据量过大导致内存溢出。