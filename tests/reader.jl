# Cross-language verification of a private native graph. No SRTC dependencies.
using Test
import VortexStreams as V

function live(feed)
    V.follow(feed; select=(:ordinal, :sequence, :payload)) do reader
        ready = timedwait(3.0; pollint=0.01) do
            V.poll!(reader)
            V.checkpoint(reader).rows > 0
        end
        @test ready == :ok
        ordinal = only(V.readblock(reader, :ordinal))
        sequence = only(V.readblock(reader, :sequence))
        payload = Array(only(V.readblock(reader, :payload)))
        return (; ordinal, sequence, payload)
    end
end

function verify(feed, sample, expected)
    snapshot = V.snapshot(joinpath(feed.dataset.path, String(feed.name), "data"))
    @test snapshot.sync && snapshot.stop > 0 && V.verify(snapshot)
    V.timeline(feed) do index
        @test V.finished(index)
        window = V.window(index)
        sequence = V.read(window, :sequence)
        @test all(i -> sequence[i] == sequence[i-1] + 1, 2:length(sequence))
        @test sequence[sample.ordinal] == sample.sequence
        @test V.read(window, :ordinal) == 1:length(index)
        @test V.read(window, :pts) == 1000 .* sequence
        @test all(==(-1), V.read(window, :dts_offset))
        @test all(x -> isodd(x), V.read(window, :valid))
        times = V.read(window, :timestamp)
        @test issorted(times)
        values = V.read(window, :payload)
        @test size(values) == (size(expected)..., length(index))
        @test reinterpret(UInt8, vec(sample.payload)) == reinterpret(UInt8, vec(expected))
        for row in eachslice(values; dims=ndims(values))
            @test reinterpret(UInt8, vec(row)) == reinterpret(UInt8, vec(expected))
        end
        return last(times)
    end
end

@testset "native live and sealed feeds" begin
    root = only(ARGS)
    feeds = V.tables(V.open_dataset(joinpath(root, "dataset")))
    first_grid = live(feeds.grid)
    first_trace = live(feeds.trace)
    println("observed")
    flush(stdout)
    # Deliberately stop reading. No acknowledgement goes to the recorder.
    @test timedwait(() -> isfile(joinpath(root, "stop.json")), 15.0) == :ok
    grid_stop = verify(feeds.grid, first_grid, reshape(UInt16[1,2,3,4,5,65535], 2, 3))
    trace_stop = verify(feeds.trace, first_trace, Float32[reinterpret(Float32, 0x7fc00023), -0.0, 1])
    @test trace_stop > grid_stop
end
