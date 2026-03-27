# 任务三使用说明

### 生成user_preference

```
lab5-3.3-SNAPSHOT.jar  org.example.UserPreferenceAnalysis /user/root/FinalExp/FinalExp1/dataset/ratings.csv /user/root/FinalExp/FinalExp1/dataset/to_read.csv /user/gr11/FinalExp/task1_books_simplified /user/gr11/FinalExp/task1_book_tags_flattened
/user/gr11/FinalExp/user_preference
```

### 生成year_index

```
lab5-3.3-SNAPSHOT.jar  org.example.YearIndexHandle /user/gr11/FinalExp/task1_books_simplified /user/gr11/FinalExp/year_index
```

### 生成特征向量

```
lab5-3.3-SNAPSHOT.jar  org.example.FeatureVectorDriver /user/gr11/FinalExp/user_preference /user/root/FinalExp/FinalExp1/dataset/tags.csv /user/gr11/FinalExp/year_index /user/gr11/FinalExp/user_feature_vector
```

### 生成用户聚类

```
lab5-3.3-SNAPSHOT.jar  org.example.KMeansDriver /user/gr11/FinalExp/user_feature_vector /user/gr11/FinalExp/kmeans
```

### 生成聚类偏好

```
lab5-3.3-SNAPSHOT.jar  org.example.ClusterPreferenceDriver /user/gr11/FinalExp/user_preference /user/gr11/FinalExp/kmeans/clusters /user/gr11/FinalExp/task3_cluster_preference
```