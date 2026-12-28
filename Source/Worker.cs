using System.IO.Compression;

namespace RimParallel;

// A single bounded worker per game. Jobs own only immutable strings and private arrays.
// The consumer polls on the main thread. A replacement session cannot receive old data.
public sealed class Worker : IDisposable
{
    const int MaxEncoded = 32*1024*1024;
    const int MaxRaw = 96*1024*1024;
    sealed record Job(int Map,int Parent,string Text);
    readonly object gate=new();
    readonly Dictionary<int,Job> pending=new();
    readonly Queue<Job> waiting=new();
    readonly Dictionary<int,byte[]> ready=new();
    bool running,disposed;
    int failures;
    public int Failures => Volatile.Read(ref failures);
    public Action<byte[],int,int>? Validate {private get;init;}
    public Worker() {}
    public Worker(Action<byte[],int,int> validate) => Validate=validate;

    public bool Offer(int map,int parent,string text)
    {
        if(map<0 || parent<0 || string.IsNullOrEmpty(text) || text.Length>MaxEncoded) return false;
        lock(gate)
        {
            if(disposed || pending.Count>=2 || pending.ContainsKey(map))return false;
            var job=new Job(map,parent,text);
            pending.Add(map,job);
            waiting.Enqueue(job);
            if(!running){running=true;Task.Run(Loop);}
            return true;
        }
    }

    bool Current(Job job)=> !disposed && ReferenceEquals(pending.GetValueOrDefault(job.Map),job);
    void Loop()
    {
        while(true)
        {
            Job job;
            lock(gate)
            {
                if(disposed || waiting.Count==0){running=false;return;}
                job=waiting.Dequeue();
                if(!Current(job))continue;
            }
            try
            {
                var bytes=Convert.FromBase64String(job.Text);
                if(bytes.Length<18) throw new InvalidDataException();
                uint size=System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(bytes.Length-4));
                if(size==0 || size>MaxRaw)throw new InvalidDataException();
                using var gzip=new GZipStream(new MemoryStream(bytes,false),CompressionMode.Decompress);
                byte[] raw=new byte[size];
                for(int pos=0;pos<raw.Length;){
                    lock(gate)if(!Current(job))break;
                    int read=gzip.Read(raw,pos,Math.Min(65536,raw.Length-pos));
                    if(read==0)throw new InvalidDataException();
                    pos+=read;
                }
                lock(gate)if(!Current(job))continue;
                if(gzip.ReadByte()!=-1)throw new InvalidDataException();
                Validate?.Invoke(raw,job.Map,job.Parent);
                lock(gate)if(Current(job))ready[job.Map]=raw;
            }
            catch(Exception)
            {
                lock(gate)if(Current(job)){pending.Remove(job.Map);Interlocked.Increment(ref failures);}
            }
        }
    }

    public byte[]? Take(int map,int parent,string text)
    {
        lock(gate)
        {
            if(!pending.TryGetValue(map,out var job) || job.Parent!=parent || !ReferenceEquals(job.Text,text))return null;
            if(!ready.Remove(map,out var data))return null;
            pending.Remove(map);
            return data;
        }
    }

    public void Forget(int map)
    {
        lock(gate){
            pending.Remove(map);
            ready.Remove(map);
            int n=waiting.Count;
            while(n-->0){var j=waiting.Dequeue();if(j.Map!=map)waiting.Enqueue(j);}
        }
    }
    public void Dispose()
    {
        lock(gate){disposed=true;pending.Clear();ready.Clear();waiting.Clear();}
    }
}
