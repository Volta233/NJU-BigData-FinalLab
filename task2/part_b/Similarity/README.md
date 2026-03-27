```
hadoop jar Similarity [parta_output] [partb_output] [part_to_books_simplified] [part_to_ratings.csv] [part_to_book_tags_flattened]
```
### 生成books_similarity
```plaintext
/home/gr11/Similarity.jar /user/gr11/FinalExp/task2_parta /user/gr11/FinalExp/task2_books_similarity /user/gr11/FinalExp/task1_books_simplified /user/root/FinalExp/FinalExp1/dataset/ratings.csv /user/gr11/FinalExp/task1_book_tags_flattened
```

这个MapReduce作业的主要流程是计算书籍之间的相似度，主要分为以下几个步骤：

1. 数据准备阶段（setup）：
- 加载书籍元数据（作者、出版年份）

- 加载书籍标签数据

- 加载用户总数（用于归一化计算）

- 计算所有书籍的出版年份范围（用于年份相似度计算）


2. 相似度计算阶段（map）：
输入格式：每行是一个书籍对及其共同出现次数（如"book1,book2\t5"）

对每个书籍对计算4种相似度：

1. 共同用户比例（appearCount/userCount）

2. 标签相似度（Jaccard系数）

3. 作者相似度（Jaccard系数） 

4. 出版年份相似度（1-(year1-year2)/maxYearDiff）

之后对4种相似度取平均得到最终相似度分数


3. 输出阶段：
输出格式："book1,book2\tsimilarity_score"

### 优化工作
可以发现这个步骤不需要进行排序工作，只需要将book_pair 转换为 book_pair, similarity，可以仅使用 mapper 完成，减少了mapper，reducer之间的信息传播



整个过程通过单次Map作业完成，没有Reduce阶段。主要利用了书籍的元数据（作者、标签、年份）和用户行为数据（共同出现次数）来计算综合相似度。
