2	Compaction流程
2.1	概要
	BackgroundCallCompaction  防止误删除文件PendingOutputs、WaitForIngestFile锁保护
	BackgroundCompaction cfd->PickCompaction 加锁
	BackgroundCompaction  snapshot
	compaction_job.Prepare  Subcompactions Set 加锁
	compaction_job.Install  打印很多compact相关的统计信息
	InstallCompactionResults 拼装edit，VerifyCompactionFile， Consistency versions_->LogAndApply
	InstallSuperVersionAndScheduleWorkWrapper
	BackgroundCallCompaction  FindObsoleteFiles加锁
	BackgroundCallCompaction  FreeDeadColumnFamilies
2.2	详细流程
2.2.1	BackgroundCallCompaction
S1：CaptureCurrentFileNumberInPendingOutputs(); //防止误删除文件
S2：BackgroundCompaction 主要流程
S3：ReleaseFileNumberFromPendingOutputs 释放防止误删除文件
S4：FindObsoleteFiles  查找无用文件
S5：PurgeObsoleteFiles  删除文件
S6：job_context.Clean(); 清理上下文中的无用数据
2.2.2	BackgroundCompaction
	处理错误场景，bg_error
	区分mannal和auto compaction，这里主要分析auto形式
	PopFirstFromCompactionQueue取出cfd
	c.reset(cfd->PickCompaction(*mutable_cf_options, log_buffer)); 主流程之一：pick
为了并发compaction，选出后有如下操作保证继续可以并发compaction，new compaction的时候会对version进行Ref，析构UnRef

 
	区分三种场景，DelCompact、TrivalMove、FullCompact
1.	DelCompact
S1：取出level文件，形成VerSionEdit；仅包含删除
S2：LogAndApply下盘元数据；
S3：InstallSuperVersionAndScheduleWorkWrapper，更改SuperVersion
2.	TrivalMove
S1：取出level文件，形成VerSionEdit；包含删除和增加
S2：LogAndApply下盘元数据；
S3：InstallSuperVersionAndScheduleWorkWrapper，更改SuperVersion
3.	FullCompact
S1：Compaction_job->pre，->run，->install三个主要流程
S2：InstallSuperVersionAndScheduleWorkWrapper
	Compaction::ReleaseCompactionFiles
S1：MarkFilesBeingCompacted(false);，将标识位compact的文件清理标识
S2：cfd_->compaction_picker()->ReleaseCompactionFiles(this, status); UnregisterCompaction(c);解除注册的compact

2.2.3	IsTrivialMove
S1：本层文件和所有下层文件无重叠，即输入文件只有1个level，并且PathID一致
 
S2：上面条件满足后，还需要满足move后和Level N+2文件重叠不能过多
 
2.2.4	LogAndApply
S1：锁内排队，JoinBatch，leader写
S2：锁内，prepare，使用versionbuilder+edits，构建新的version，详细流程见versionbuilder
S3：解锁，【还有新建manifest文件流程，首次写或者超多最大size，以及写失败处理】
v->PrepareApply计算文件相关元数据
写manifest文件s = descriptor_log_->AddRecord(record);
S4：锁内，AppendVersion(column_family_data, v);改变cfd的curr version，前一个UnRef，新的Verson做Ref
S5：锁内唤醒本轮次一起写的线程完成，唤醒新的leader
2.2.5	InstallSuperVersionAndScheduleWorkWrapper
S1：cfd->GetSuperVersion();获取当前的SV，InstallSuperVersion使得新的version生效
S2：需要发生compaction和flush则加入队列，并调度Maybe，后台任务SchedulePendingFlush(cfd);SchedulePendingCompaction(cfd);
MaybeScheduleFlushOrCompaction();
S3：旧的Superversion的销毁，放到JobContext的Clean动作中执行
2.2.6	Cfd-> PickCompaction
 
compaction_picker_->PickCompaction流程：
先找Level N层的文件
S1：遍历所有level，找到最需要compaction，score大于1则可以compaction【防止level 0饿死，在level需要compaction时，level 1 baselevel不允许做compact】
S2：PickCompactionBySize，选出level中最大的文件，且没有在compaction（和上一层），且下一层文件和它Range重叠的也没有在做compaction
S3：ExpandWhileOverlapping，扩展本层文件，overlap，确保本层都选中了
 
S4：FilesRangeOverlapWithCompaction，新选出的所有level的文件，是否和当前在做compaction的文件有范围重叠，每一个compaction必须保证彼此之间KeyRange是不重叠的。
S5：对于Level 0 S4：vstorage->GetOverlappingInputs(0, &smallest, &largest, &inputs.files);选出所有重叠的level 0文件，然后在校验一次level base的文件是否有重叠的在做compact
以下
然后找Level N+1文件：
S6：SetupOtherInputs，找到level+1层的文件，找的逻辑是根据input文件的KeyRange，找Level N+1的KeyRange的文件范围，要确保这些找出的文件没有在compact，找完后做一次ExpandWhileOverlapping确保所有Key都在，然后一个小技巧：从output文件中，尝试看看能不能在扩大一次input文件
 
std::vector<CompactionInputFiles> compaction_inputs({inputs}，{outputs});选出参与compact的文件
S7：GetGrandparents(vstorage, inputs, output_level_inputs, &grandparents);找出Level N+2的KeyRange重叠文件，Compact过程中需要这个做判断是否提早结束Compact，如果新产生的一个文件已经和LevelN+2很多文件有范围重叠，就会提早结束这个文件，防止后续compact负担过重
S7：new Compaction  MarkFilesBeingCompacted会把相关文件标识正在参与compact
 
S8：注册RegisterCompaction(c)，更新level0_compactions_in_progress_和compactions_in_progress_
 
S9：vstorage->ComputeCompactionScore重新计算score，已经加入compact的文件不参与分数计算，在这里更新分数
 
2.2.7	ComputeCompactionScore
	Level 0：使用文件数目
score = static_cast<double>(num_sorted_runs) /mutable_cf_options.level0_file_num_compaction_trigger;
	其他level：使用size
score = static_cast<double>(level_bytes_no_compacting) /MaxBytesForLevel(level);
计算：
ComputeFilesMarkedForCompaction
EstimateCompactionBytesNeeded
2.2.8	compaction_job.Prepare();
主题逻辑是形成SubCompaction
	c->ShouldFormSubcompactions()：首先必须要打开SubCompaction，然后必须是Level 0的compact，且level 1的文件非空
	GenSubcompactionBoundaries();
具体过程如下：
 
 
 
 
 
	下面步骤，将已经分好的KeyRange范围，依次写入每一个sub_compact
 
2.2.9	compaction_job.Run();
S1：Subcompaction，启动若干线程分别按照自己的KeyRange执行，不属于线程池的线程
S2：ProcessKeyValueCompaction，多路归并排序，写新的sst文件
S3：jion，等到所有subcompaction完成
S4：搜集统计信息
2.2.10	ProcessKeyValueCompaction
S1：build compression dictionary
S2：CreateCompactionFilter
S3：New MergeHelper merge， New MergeIter（sub_compact->c_iter.reset(new CompactionIterator）
S4：遍历Iter所有的Key Value，SST文件的IO流程详细后续分析，有两种场景会关闭当前文件，第一是文件达到1M的option，第二是文件里面的KeyRange和LevelN+2中过多的文件有overlap，也会提前关闭文件
OpenCompactionOutputFile(sub_compact);打开新的SST文件
sub_compact->builder->Add(key, value);写入SST文件
FinishCompactionOutputFile关闭当前SST文件
2.2.11	OpenCompactionOutputFile
S1：versions_->NewFileNumber拿到文件名
S2：NewWritableFile，新建文件后设置level，writable_file->SetFileLevel
S3：设置优先级SetIOPriority，建立new WritableFileWriter，建立sub_compact->builder

2.2.12	FinishCompactionOutputFile
S1：range_del_agg->AddToBuilder
S2：sub_compact->builder->Finish()调用finish，完成SST文件写操作
S3：InternalIterator* iter = cfd->table_cache()->NewIterator，马上打开文件检查一遍是否正常，并加入TableCache

2.2.13	compaction_job.Install
S1：InstallCompactionResults
S2：更新各类统计信息
S3：CleanupCompaction，Abandon没写完的调用，TableCache::Evict没写完的移除tablecache
S4：InstallCompactionResults
S1：VerifyCompactionFileConsistency，校验compact文件还live
S2：AddInputDeletions，edit加入del文件
S3：遍历所有sub，添加增加的文件到edit，compaction->edit()->AddFile
S4： versions_->LogAndApply更新manifest文件和更新version版本

2.2.14	FindObsoleteFiles  （全程加锁，访问db的version元数据）
区分full scan和normal scan
S1：disable_delete_obsolete_files_，开关打开就不删除文件了
S2：判断是否需要full scan，除了force=true之外，默认6个小时一次fullscan
S3：排除compact正在写的文件pending_outputs_
S4：versions_->GetObsoleteFiles，拿到所有引用计数为0的文件，文件的引用计数由version维护，version析构会检查文件引用计数为0，则将文件添加到versionset的obsolete_files_中，在GetObsoleteFiles，会从这个列表中取，过滤条件目前是pending_output
S5：versions_->AddLiveFiles，遍历该cfd所有live的versions，遍历每个version的level，每个文件，依次添加到live_list中，非常耗时
S6：添加manifest和wal等等需要释放的资源文件列表
S7：对于全量扫描，调用env_->GetChildren拿到所有待删除的文件，放入job_context->full_scan_candidate_files
2.2.15	PurgeObsoleteFiles  
S1：state.manifest_file_number == 0，校验是否进行了FindObsoleteFiles，如果没有，直接返回
S2：vector转换为哈希表，方便查找，sst_live_map
S3：所有待删除备选文件放入，candidate_files，排序，去重
S4：区分不同文件，校验是否需要删除
S5：DeleteObsoleteFileImpl来即时删除，SchedulePendingPurge来延时删除
S6：最终调用env_->DeleteFile完成删除动作

