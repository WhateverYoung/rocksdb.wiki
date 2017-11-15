1	Flush流程
1.1	概要
	BackgroundCallFlush：防止误删除文件PendingOutputs
	BackgroundFlush 访问flush_queue_，判断shutting_down_等等保护
	FlushMemTableToOutputFile snapshots保护
	FlushMemTableToOutputFile  flush_job.PickMemTable();保护cfd-> imm_-> current_->memlist_,保护cfd中的immu list version
	flush_job.Run
	WriteLevel0Table()   保护edit_->AddFile
	InstallMemtableFlushResults vset->LogAndApply 保护
	InstallSuperVersionAndScheduleWorkWrapper，install new SuperVersion保护super_version
	BackgroundCallFlush  FindObsoleteFiles加锁

1.2	详细流程
1.2.1	调度过程
什么场景触发一次Flush？
Flush是否可以并发？
一次有效的Flush是如何产生的？
每次Flush如何选择memtable，会产生几个L0的文件？
当有错误发生会如何处理？

1.2.2	执行过程

1.2.3	BackgroundCallFlush
S1：CaptureCurrentFileNumberInPendingOutputs(); //防止误删除文件
S2：BackgroundFlush 主要流程
S3：ReleaseFileNumberFromPendingOutputs 释放防止误删除文件
S4：FindObsoleteFiles  查找无用文件
S5：PurgeObsoleteFiles  删除文件
S6：job_context.Clean(); 清理上下文中的无用数据
1.2.4	BackgroundFlush
S1：处理错误场景，bg_error
S2：PopFirstFromFlushQueue，取出cfd
S3：FlushMemTableToOutputFile，进行flush动作
S4：cfd-UnRef
1.2.5	FlushMemTableToOutputFile
S1：获取snapshot_seqs
S2：创建flush_job
S3：flush_job.PickMemTable();
S4：s = flush_job.Run(&file_meta);
S5：InstallSuperVersionAndScheduleWorkWrapper
S6：bg_error_ = s;，出错后，使得DB只读
S7：sfm->OnAddFile(file_path);
1.2.6	PickMemTable 锁内
S1：cfd_->imm()->PickMemtablesToFlush(&mems_);，选出flush的imm
S2：edit_ = m->GetEdits();使用第一个mem的edit记录本次edit
S3：meta_.fd = FileDescriptor(versions_->NewFileNumber(), 0, 0);文件名确定
S4：base_ = cfd_->current();得到基础version，同时Ref
1.2.7	flush_job.Run
S1：Status s = WriteLevel0Table();，写L0文件
S2：失败cfd_->imm()->RollbackMemtableFlush，回滚flush结果
S3：成功s = cfd_->imm()->InstallMemtableFlushResults，install flush结果，如果执行失败，bg_err设置，DB成为只读
S4：RecordFlushIOStats();输出统计信息
1.2.8	WriteLevel0Table
S1：遍历所有选中的mems，建立iter
S2：根据每个mems的iter，建立merge iter
S3：s = BuildTable 写level 0文件
S4：base_->Unref();
S5：edit_->AddFile，将文件加入到Level 0
S6：搜集统计信息
1.2.9	BuildTable
S1：s = NewWritableFile(env, fname, &file, env_options);新建文件
WritableFileWriter新建writer，NewTableBuilder新建builder，三部曲
S2：建立MergeIter，遍历iter，builder->Add(key, value);添加到L0文件
S3：最后失败则builder->Abandon();成功则builder->Finish();
S4：搜集统计信息builder->GetTableProperties()
S5：file_writer->Sync + file_writer->Close
S6：Verify that the table is usable，table cache打开文件读一遍，看看是否正常，并加入table cache
S7：如果失败，则env->DeleteFile(fname);，删除文件
1.2.10	RollbackMemtableFlush
// If the flush was not successful, then just reset state.
// Maybe a succeeding attempt to flush will be successful.
将imm的状态设置回原来的状态，等待下一次flush
1.2.11	InstallMemtableFlushResults
S1：设置flush成功的标记位，flush_completed_，file_number_
S2：if (commit_in_progress_) ，如果有一个人进入，其他人就可以退出
// Only a single thread can be executing this piece of code
commit_in_progress_ = true;
// Retry until all completed flushes are committed. New flushes can finish
// while the current thread is writing manifest where mutex is released.
while (s.ok()) {  就是说，当前进入的线程，要对后续所有进来的线程负责，直到没有flush线程从if (commit_in_progress_)中退出，即如下的退出条件：
要么待flush的memtable为空，要么最近的一次的flush还尚未完成!memlist.back()->flush_completed_，就等他完成的时候自己进入就可以了
 
S3：从后向前遍历，每个batch的filenum是一致的，用一个edit下盘，不同batch都放入edit_list，但是batchcount是memtable的个数 
S4：s = vset->LogAndApply写manifest文件，更新version
S5：InstallNewVersion();创建mentablelist的新MemTableListVersion
S6：元数据更新成功：遍历所有batch，即所有flush的mem，依次执行current_->Remove，memlist_.remove(m);从待flush中取出，查看内存中可以maintain多少了mem，放入his，或者直接删除
S7：元数据更新失败：重新设置mem的状态，等待下次flush

1.2.12	InstallSuperVersionAndScheduleWorkWrapper
详见2.2.5
