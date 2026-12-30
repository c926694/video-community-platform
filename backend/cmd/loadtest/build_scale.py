from pathlib import Path
import argparse
import json
import shutil
import subprocess
import tarfile
import tempfile

root = Path(__file__).resolve().parents[2]
out = root.parent / '.work' / 'scale'
out.mkdir(parents=True, exist_ok=True)
parser = argparse.ArgumentParser()
parser.add_argument('--historical', action='store_true')
args = parser.parse_args()
files = {}
target = 'bench'
if args.historical:
    # 导出旧版本到独立目录，保持当前工作目录不变。
    commit = '14bb4df7ba675f936cf6fe035a6afd0d0b8a12d7'
    archive = out / 'historical.tar'
    subprocess.run(['git', 'archive', '-o', str(archive), commit, 'backend'], cwd=root.parent, check=True)
    folder = Path(tempfile.mkdtemp(dir=out))
    with tarfile.open(archive) as tar:
        tar.extractall(folder, filter='data')
    previous = folder / 'backend'
    shutil.copytree(root / 'cmd/loadtest', previous / 'cmd/loadtest', dirs_exist_ok=True)
    root = previous
    target = 'historical'
    out = folder


def inject(name, *changes):
    src = root / name
    dest = out / src.name
    data = src.read_text()
    for anchor, replacement in changes:
        if data.count(anchor) != 1:
            raise ValueError(f'{name} 找不到唯一位置 {anchor}')
        data = data.replace(anchor, replacement)
    dest.write_text(data)
    files[str(src)] = str(dest)


# 只在独立压测程序内加入直查入口和计数器。
inject('internal/modules/video/catalog.go',
       ('"context"', '"context"\n"sync/atomic"'),
       ('func (s *Service) DetailByCode', '''var LoadDirect atomic.Bool
var LoadReads atomic.Int64
func (s *Service) DetailByCode'''),
       ('result := s.detailLoads.DoChan', '''if LoadDirect.Load() {
        LoadReads.Add(1)
        row,err:=s.store.byCode(ctx,code,false)
        if err!=nil{return videoDetail{},err}
        if row.Status!=statusPublished{return videoDetail{},errcode.VideoNotFound}
        return s.buildDetail(ctx,row)
       }
       result := s.detailLoads.DoChan'''),
       ('var detail *videoDetail\n\tttl :=', 'LoadReads.Add(1)\n var detail *videoDetail\n ttl :='))
inject('cmd/loadtest/scale.go',
       ('"flag"', '"flag"\n"simple_bilibili/backend/internal/modules/video"'),
       ('var directMode func(bool)', 'var directMode = video.LoadDirect.Store'),
       ('var sourceReads func() int64', 'var sourceReads = video.LoadReads.Load'))
inject('internal/modules/social/consumer.go',
       ('"context"', '"context"\n"sync/atomic"'),
       ('if err := s.outbox.Delete(ctx, row.ID);', 'if row.Topic==mq.DynamicFanoutTopic { Sent.Add(1) }; if err := s.outbox.Delete(ctx, row.ID);'),
       ('func (s *Service) fanoutBatch', 'var Sent atomic.Int64\nvar Completed = make(chan int64, 32)\nfunc (s *Service) fanoutBatch'),
       ('if err := s.fanout(ctx, id); err != nil {\n\t\t\treturn err\n\t\t}',
        'if err := s.fanout(ctx, id); err != nil { return err }; select {case Completed <- id: case <-ctx.Done():return ctx.Err()}'))
inject('cmd/loadtest/scale_social.go',
       ('"fmt"', '"fmt"\n"simple_bilibili/backend/internal/modules/social"'),
       ('var publishedCount func() int64', 'var publishedCount = social.Sent.Load'),
       ('var fanoutDone <-chan int64', 'var fanoutDone = social.Completed'))
# 暴露同一消费入口，两个版本都按 64 条分批。
inject('internal/modules/video/stats_consumer.go',
       ('func (s *Service) consumeStatBatch', 'func (s *Service) LoadBatch'),
       ('s.consumeStatBatch', 's.LoadBatch'))
bindings = """
func init(){
 initialScore=func(weight float64,at time.Time)float64{return hotrank.Apply(0,weight,at)}
 applyBatch=func(ctx context.Context,a *bootstrap.App,b []rocketmq.Message)error{
 return a.Modules.Video.LoadBatch(ctx,b,0)
 }
}
"""
imports = '"time"\n"simple_bilibili/backend/internal/pkg/hotrank"'
if args.historical:
    imports = '"time"'
    bindings = """
func init(){
 initialScore=func(weight float64,at time.Time)float64{return 0}
 applyBatch=func(ctx context.Context,a *bootstrap.App,b []rocketmq.Message)error{
 return a.Modules.Video.LoadBatch(ctx,b)
 }
 refreshRanks=func(ctx context.Context,a *bootstrap.App)error{return a.Modules.Recommend.RefreshHotScores(ctx)}
}
"""
inject('cmd/loadtest/scale_rank.go',
       ('"time"', imports),
       ('var applyBatch ', bindings + '\nvar applyBatch '))
overlay = out / 'overlay.json'
artifact = (out.parent if args.historical else out) / target
overlay.write_text(json.dumps({'Replace': files}))
subprocess.run(['go', 'build', '-overlay', str(overlay), '-o', str(artifact), './cmd/loadtest'], cwd=root, check=True)
