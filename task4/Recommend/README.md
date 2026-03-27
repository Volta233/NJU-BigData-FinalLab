## GenR
从 to_read.csv 和 ratings.csv 生成 图书集合R，格式
```
user_id   book_id1,book_id2,....
```
## GenW1
图书集合 R 作分布式缓存，books_simplified, user_cluster, cluster_preference 作为输入。

从该用户所在类簇中提取类簇偏好信息：偏好标签、偏好作者、偏好年代段

books_simplified 格式：book_id, goodreads_book_id, best_book_id, work_id, authors, original_publication_decade, title

user_cluster 格式：user_id\t cluster_id

cluster_preference 格式：cluster_id \t tags={tag_id1}:{t_num1}|{tag_id2}:{t_num2}|…;authors={author1}:{a_num1}|{author2}:{a_num2}|…;years={year1}:{y_num1}|{year2}:{y_num2}|…

GenW1 任务:
1. 从该用户所在类簇中提取类簇偏好信息：偏好标签、偏好作者、偏好年代段；
2. 加载 R 集合
3. 从 books_simplified 中找出与提取出的类簇偏好信息相似度最高的 10+|𝑅|本的图书，作为候选图书集 C，不足10+|𝑅|本则全部保留；
4. 从 C 中排除出现在 R 中的图书，形成推荐集合 𝑊1，即 𝑊1=𝐶−𝑅。

cluster 与 book 的相似度计算：
-  tags 相似度：计算 Jaccard 系数（ |tags 集合交集| / |tags 集合并集| ）；
-  authors 相似度：计算 Jaccard 系数（ |authors 集合交集| / |authors 集合并集| ）；（注意一本图书可能有多个作者）
- 出版年代相似度：1 –(绝对年份差 / 数据集中图书的最大年份差)（例如1980s 和 2010s：1−
 |1980 −2010|
 𝑀𝑎𝑥_𝑌𝑒𝑎𝑟_𝐺𝑎𝑝
）；,cluster 的年代取cluster所有偏好年代的均值
- 总相似度：1/3(tag相似度+authors相似度+出版年份相似度)
## GenW2
图书集合 R 作分布式缓存，book_similarity 作为输入。

读取 R 时制作倒排，倒排存储为 book_id 在哪些 user_id 的 R 中出现过。同时存储每个用户 R 的大小。

mapper 存储每个用户候选推荐列表(双map,(user_id, (book_id, sim)))，对每个 book_similarity `book_id1,book_id2 sim`，向R中有 book_id1 的用户推荐 book_id2, 向 R 中有 book_id2 的用户推荐 book_id1, 权重为 sim(更新时取最大值)。

最后mapper对所有用户的候选推荐列表按照相似度排序，每个用户输出至多$10+|R|$本书。格式为
```
user_id book_id,sim
```

reducer 对R制作正排，对所有的 value，取相似度最大的 $10+|R|$个，然后过滤 R 中图书。形成 W2

首先对 books_similarity 制作一张表，得到每本书的 top N 相似度图书（大小足以存放在内存中）。book_similarity 格式 `book_id1, book_id2 similarity`。（N目前取10）

然后

格式为：
```
user_id book_id1,book_id2,...
```

### 生成R，W1，W2和最终推荐recommend

/*
    * 0. books_simplified(dir)
    * 1. book_tags_flattened(dir)
    * 2. books_similarity (dir)
    * 3. ratings.csv
    * 4. to_read.csv
    * 5. user_cluster(dir)
    * 6. cluster_preference(dir)
    * 7. R (output)
    * 8. W1 (output)
    * 9. topNBook(output)
    * 10. W2 (output)
    * 11. Recommend (final output)
*/

```
Recommend.jar /user/gr11/FinalExp/task1_books_simplified /user/gr11/FinalExp/task1_book_tags_flattened /user/gr11/FinalExp/task2_books_similarity /user/root/FinalExp/FinalExp1/dataset/ratings.csv /user/root/FinalExp/FinalExp1/dataset/to_read.csv /user/gr11/FinalExp/kmeans/clusters /user/gr11/FinalExp/task3_cluster_preference /user/gr11/FinalExp/task4_R /user/gr11/FinalExp/task4_W1 /user/gr11/FinalExp/task4_topN /user/gr11/FinalExp/task4_W2  /user/gr11/FinalExp/task4_recommend  



```

### 主要流程
1. 基于`to_read.csv`和`ratings.csv`，生成`R`集合
2. 基于`R`集合，`books_simpilfied`，`book_tags_flattened`，`user_cluster`和`cluster_preference`，生成`W1`集合
3. 基于`R`集合，`books_similarity`，生成`W2`集合
4. 结合`W1`和`W2`集合，生成不同权重的推荐列表

### 结果截图
#### 生成R
#### 生成W1
#### 生成W2
#### 生成最终推荐列表

### 优化工作
`R` 集合体积过大，无法作为内存缓存存储。这里将`R`集合本身也作为mapreduce的输入数据源之一。使用`FileSplit`来确定数据来源，从而减少了内存使用量



