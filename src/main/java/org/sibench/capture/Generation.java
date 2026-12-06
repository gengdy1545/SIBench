package org.sibench.capture;

import org.sibench.config.Digests;
import static org.sibench.config.ConfigValues.*;
import com.google.gson.GsonBuilder;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.sibench.config.BenchmarkSelection;
import org.sibench.config.BenchmarkSelection.Mode;
import org.sibench.config.SibenchConfig;
import org.sibench.config.Engine;
import org.sibench.schema.SourceSchema;
import org.sibench.workloads.ScaleInspector;
import org.sibench.workloads.HybenchParameters;

/** Selected native clients share one fresh database each, from load through publication. */
public final class Generation {
    private Generation() {}
    record Input(BenchmarkSelection selection,Map<String,Object> document,SourceSchema source,
            Path build,Path output,Map<String,Object> buildIdentity,
            Map<String,Long> baselineRows,Map<String,Object> parameters) {
        Map<String,Object> nativeConfig(){return object(document,"native");}
        Duration timeout(){return Duration.ofMinutes(positive(nativeConfig(),"timeout_minutes"));}
    }
    record NativeBuild(Path directory,Map<String,Object> identity,Map<String,Object> settings) {}
    record Plan(Path root,Map<String,Object> runtime,Map<Engine,NativeBuild> engines,List<Input> inputs,
            List<BenchmarkSelection> selections) {}

    /** Validate every selected input before creating any run output or launching a database. */
    static Plan plan(Path root,Path configuration)throws Exception {
        root=root.toRealPath();var runtime=SibenchConfig.read(root.resolve(configuration));
        var selections=BenchmarkSelection.read(root,runtime).stream().filter(BenchmarkSelection::generate).toList();
        for(var selection:selections)require(selection.workloads().size()==1,
                "Ordered HyBench stages require prepare-cdc and pixels-experiment; native generate selects one workload");
        var engines=new java.util.EnumMap<Engine,NativeBuild>(Engine.class);
        for(var selection:selections)if(!engines.containsKey(selection.engine())) {
            Engine engine=selection.engine();var settings=SibenchConfig.engine(root,runtime,engine);
            Path build=NativeBuildCheck.engineDirectory(root,settings,engine.configName()).toRealPath();
            var identity=switch(engine) {
                case POSTGRES -> NativeBuildCheck.verifyPostgres(root,build);
                case ROCKSDB -> NativeBuildCheck.verifyRocks(root,build);
                case PIXELS -> throw new IllegalArgumentException("Pixels Traces come from prepare-cdc and pixels-experiment");
            };
            engines.put(engine,new NativeBuild(build,identity,settings));
        }
        var plan=inputs(root,runtime,selections,engines,null);
        validatePublication(plan);
        return plan;
    }

    /** Native and Pixels generation share publication checks before starting any database. */
    static void validatePublication(Plan plan)throws IOException {
        var destinations=new ArrayList<Path>();
        for(var selection:plan.selections()) {
            Path destination=freshDirectory(selection.directory());
            for(Path previous:destinations)require(!destination.startsWith(previous)&&!previous.startsWith(destination),"Overlapping Trace directories");
            destinations.add(destination);
            for(var input:plan.inputs()) {
                require(!destination.startsWith(input.output())&&!input.output().startsWith(destination),
                        "Trace directory must not overlap any generation working output");
                if(selection.benchmark().equals(input.selection().benchmark()))
                    require(Files.getFileStore(existingAncestor(destination.getParent())).equals(
                            Files.getFileStore(existingAncestor(input.output().getParent()))),
                            "Trace directory and generation working output must use the same filesystem");
            }
            if(selection.upload()!=null)org.sibench.config.ObjectStore.of(plan.runtime(),selection.upload());
        }
    }

    /** Preparation has one source entry, which may select ordered HyBench stages. */
    static BenchmarkSelection preparationSelection(Path root,Map<String,Object> runtime,String... benchmarks)throws IOException {
        var supported=Set.of(benchmarks);
        var selected=BenchmarkSelection.read(root,runtime).stream()
                .filter(s->supported.contains(s.benchmark())).toList();
        require(selected.size()==1,"Preparation requires exactly one selected benchmark entry from: "+String.join(", ",benchmarks));
        return selected.get(0);
    }

    static Plan csvPlan(Path root,Path configuration,Path output)throws Exception {
        root=root.toRealPath();var runtime=SibenchConfig.read(root.resolve(configuration));
        return inputs(root,runtime,List.of(preparationSelection(root,runtime,"hybench")),Map.of(),output);
    }

    static Plan inputs(Path root,Map<String,Object> runtime,List<BenchmarkSelection> selections,
            Map<Engine,NativeBuild> engines,Path csvOutput)throws Exception {
        var inputs=new ArrayList<Input>();
        var groups=new LinkedHashMap<String,List<BenchmarkSelection>>();
        for(var selection:selections) {
            String group=selection.benchmark().equals("ycsb")?"ycsb":selection.benchmark()+":"+selection.name();
            groups.computeIfAbsent(group,ignored->new ArrayList<>()).add(selection);
        }
        for(var group:groups.values()) {
            var selection=group.get(0);
            require(group.size()==1||selection.benchmark().equals("ycsb"),"Only YCSB supports multiple named workloads per source run");
            var document=parse(Files.readString(selection.config()));
            keys(document,Set.of("schema_version","purpose","benchmark","source","native","trace","artifacts"));
            secondaryIndexes(document);
            requestTarget(document);
            require(integer(document,"schema_version")==1&&string(document,"purpose").equals("native_capture"),"Expected native_capture profile");
            keys(object(document,"source"),Set.of("path"));keys(object(document,"artifacts"),Set.of("directory"));
            var source=SourceSchema.read(root,document);var nativeConfig=object(document,"native");
            validateNative(selection.benchmark(),nativeConfig);
            if(!selection.benchmark().equals("hybench")) {
                var workloads=new LinkedHashMap<String,Object>();
                for(var member:group)workloads.put(member.singleWorkload(),object(object(nativeConfig,"workloads"),member.singleWorkload()));
                nativeConfig.put("workloads",workloads);document.put("native",nativeConfig);
                source=SourceSchema.of(selection.benchmark(),source.source(),nativeConfig);
            }
            var parameters=selection.benchmark().equals("hybench")?HybenchParameters.read(source.source(),nativeConfig):Map.<String,Object>of();
            var baselineRows=parameters.isEmpty()?ScaleInspector.nativeRows(root,document):HybenchParameters.rows(parameters);
            Path client=root.resolve(string(nativeConfig,"build_directory")).toRealPath();
            String configured=string(object(document,"artifacts"),"directory");
            if(selection.mode()==Mode.CAPTURE&&csvOutput==null)
                configured=Path.of(configured).resolve(selection.singleWorkload()).toString();
            Path output=outputDirectory(root,csvOutput==null?configured:csvOutput.toString());
            for(var previous:inputs)require(!output.startsWith(previous.output())&&!previous.output().startsWith(output),"Overlapping generation outputs");
            var identity=NativeBuildCheck.verify(root,selection.benchmark(),source.source(),client,source.sourceCommit());
            inputs.add(new Input(selection,document,source,client,output,identity,Map.copyOf(baselineRows),parameters));
        }
        return new Plan(root,runtime,Map.copyOf(engines),List.copyOf(inputs),List.copyOf(selections));
    }

    static Path outputDirectory(Path root,String configured) throws IOException {
        Path output=root.resolve(configured).toAbsolutePath().normalize();
        require(output.startsWith(root.resolve("results/capture"))&&!output.equals(root.resolve("results/capture")),
                "Generation output must be under results/capture");
        require(!Files.exists(output,java.nio.file.LinkOption.NOFOLLOW_LINKS),"Generation output already exists: "+output);
        Path ancestor=existingAncestor(output.getParent());
        output=ancestor.toRealPath().resolve(ancestor.relativize(output)).normalize();
        require(output.startsWith(root.resolve("results/capture")),"Generation output escapes results/capture");
        return output;
    }

    static Path freshDirectory(Path path)throws IOException {
        path=path.toAbsolutePath().normalize();
        require(!Files.exists(path,java.nio.file.LinkOption.NOFOLLOW_LINKS),"Output already exists: "+path);
        Path parent=existingAncestor(path.getParent());
        return parent.toRealPath().resolve(parent.relativize(path)).normalize();
    }

    private static Path existingAncestor(Path parent) {
        while(parent!=null&&!Files.exists(parent,java.nio.file.LinkOption.NOFOLLOW_LINKS))parent=parent.getParent();
        require(parent!=null&&Files.isDirectory(parent),"Invalid output parent");
        return parent;
    }

    static boolean secondaryIndexes(Map<String,Object> document) {
        if (!document.containsKey("trace")) return false;
        var trace = object(document,"trace");
        keys(trace,Set.of("secondary_indexes", "workload_requests"));
        return bool(trace,"secondary_indexes");
    }

    static long requestTarget(Map<String,Object> document) {
        if (!document.containsKey("trace")) return 0;
        var trace = object(document,"trace");
        return trace.containsKey("workload_requests") ? positive(trace,"workload_requests") : 0;
    }

    static void validateNative(String benchmark,Map<String,Object> n) {
        var common=Set.of("build_directory","timeout_minutes");
        var allowed=new java.util.HashSet<>(common);
        allowed.addAll(switch(benchmark) {
            case "ycsb"->Set.of("recordcount","insertstart","fieldcount","fieldlength",
                    "fieldlengthdistribution","insertorder","zeropadding","threads","load_threads","workloads");
            case "sysbench"->Set.of("tables","table-size","auto-inc","skip-trx",
                    "rand-seed","rand-type","threads","prepare_threads","workloads");
            case "hybench"->Set.of("sf","clients","xp_transaction_clients","xp_query_clients",
                    "phase_duration_minutes","parameters");
            default->throw new IllegalArgumentException("Unknown benchmark");
        });keys(n,allowed);
        require(positive(n,"timeout_minutes")<=1440,"timeout_minutes exceeds 1440");string(n,"build_directory");
        if(benchmark.equals("hybench")) {
            require(string(n,"sf").matches("[1-9][0-9]*x"),"Invalid HyBench scale");
            HybenchParameters.validate(n);
            for(String key:List.of("clients","xp_transaction_clients"))
                require(positive(n,key)<=256,"Invalid HyBench client count");
            require(integer(n,"xp_query_clients")>=0&&integer(n,"xp_query_clients")<=256,"Invalid HyBench query client count");
            var phases=object(n,"phase_duration_minutes");keys(phases,Set.of("tp","xp"));
            for(String phase:List.of("tp","xp"))require(positive(phases,phase)<=1440,"Invalid phase duration");
            return;
        }
        require(positive(n,"threads")<=256,"Client threads exceeds 256");
        if(benchmark.equals("ycsb")) {
            positive(n,"recordcount");
            require(integer(n,"insertstart")>=0&&integer(n,"zeropadding")>=1,"Invalid YCSB key range");
            Math.addExact(integer(n,"insertstart"),integer(n,"recordcount"));
            require(positive(n,"fieldcount")<=1024,"Too many YCSB fields");positive(n,"fieldlength");
            require(positive(n,"load_threads")<=64,"Too many load threads");
            require(Set.of("hashed","ordered").contains(string(n,"insertorder")),"Invalid YCSB insert order");
            require(Set.of("constant","uniform","zipfian").contains(string(n,"fieldlengthdistribution")),"Invalid field length distribution");
        }else {
            require(positive(n,"tables")<=10000,"Too many sysbench tables");positive(n,"table-size");
            require(positive(n,"prepare_threads")<=64,"Too many prepare threads");
            bool(n,"auto-inc");bool(n,"skip-trx");require(integer(n,"rand-seed")>=0,"Negative random seed");
            // The pinned sysbench accepts only these distributions.
            require(Set.of("uniform","gaussian","pareto","zipfian").contains(string(n,"rand-type")),"Invalid random distribution");
        }
        var workloads=object(n,"workloads");require(!workloads.isEmpty(),"At least one workload is required");
        var names=benchmark.equals("ycsb")?Set.of("workloada","workloadb","workloadc","workloadf","workloadd","workloade"):
                Set.of("oltp_read_write","oltp_update_index","oltp_update_non_index","oltp_delete","oltp_insert","oltp_point_select");
        for(String name:workloads.keySet()) {
            var workload=object(workloads,name);
            if(benchmark.equals("sysbench")) {
                // A workload is a named run of one script; the exponent belongs to the run, required exactly when it is used.
                require(name.matches("[a-z0-9][a-z0-9_]*"),"Invalid sysbench workload name: "+name);
                require(names.contains(string(workload,"script")),"Unsupported sysbench script: "+workload.get("script"));
                boolean zipfian=string(n,"rand-type").equals("zipfian");
                var options=new java.util.HashSet<>(Set.of("script","events","point-selects","range-selects"));
                if(zipfian)options.add("rand-zipfian-exp");
                keys(workload,options);
                if(workload.containsKey("point-selects"))require(integer(workload,"point-selects")>=0,"Negative point-selects");
                if(workload.containsKey("range-selects"))bool(workload,"range-selects");
                require(zipfian==workload.containsKey("rand-zipfian-exp"),"rand-zipfian-exp is required with, and only with, rand-type zipfian: "+name);
                if(zipfian)require(workload.get("rand-zipfian-exp") instanceof Number exponent&&Double.isFinite(exponent.doubleValue())
                        &&exponent.doubleValue()>=0,"rand-zipfian-exp must be a finite number >= 0: "+name);
            }else {
                require(names.contains(name),"Unsupported workload: "+name);
                keys(workload,Set.of("operationcount","properties"));
            }
            positive(workload,benchmark.equals("ycsb")?"operationcount":"events");
            if(workload.containsKey("properties")) {
                var properties=object(workload,"properties");keys(properties,Set.of("readallfields","writeallfields"));
                properties.keySet().forEach(key->bool(properties,key));
            }
        }
    }

    public static List<Map<String,Object>> run(Path root,Path configuration)throws Exception {
        Plan plan=plan(root,configuration);var reports=new ArrayList<Map<String,Object>>();
        for(Input input:plan.inputs()) {
            switch(input.selection().engine()) {
            case POSTGRES -> reports.add(PostgresGeneration.generate(plan,input));
            case ROCKSDB -> reports.addAll(RocksGeneration.generate(plan,input));
            }
            for(var selection:plan.selections()) {
                if(!selection.generate()||!selection.benchmark().equals(input.selection().benchmark()))continue;
                if(!selection.benchmark().equals("ycsb")&&!selection.equals(input.selection()))continue;
                Path source=input.output();
                if(selection.benchmark().equals("ycsb"))source=source.resolve(selection.singleWorkload());
                persist(plan,selection,source);
            }
        }
        return List.copyOf(reports);
    }

    static void persist(Plan plan,BenchmarkSelection selection,Path source)throws Exception {
        Path destination=freshDirectory(selection.directory());
        org.sibench.trace.TraceManifest.read(source.resolve("trace"));
        var receipt=new LinkedHashMap<String,Object>();
        receipt.put("benchmark",selection.name());receipt.put("workloads",selection.workloads());
        receipt.put("directory",destination.toString());receipt.put("manifest_sha256",Digests.sha256(source.resolve("trace/manifest.json")));
        receipt.put("local_trace_published",false);
        try {
            Files.createDirectories(destination.getParent());
            // shortcut: same-filesystem publication; add copying only when cross-filesystem output is needed.
            Files.move(source.resolve("trace"),destination);
            receipt.put("local_trace_published",true);
            if(selection.upload()!=null) {
                receipt.put("upload_path",selection.upload());
                try(var store=new InputStore(org.sibench.config.ObjectStore.of(plan.runtime(),selection.upload()))) {
                    receipt.put("upload",store.publish(destination));
                }
            }
        }catch(Exception failure) {
            receipt.put("status","failed");receipt.put("error",failure.toString());
            try{json(source.resolve("trace-publication.json"),receipt);}
            catch(IOException diagnostic){failure.addSuppressed(diagnostic);}
            throw failure;
        }
        receipt.put("status","complete");
        json(source.resolve("trace-publication.json"),receipt);
    }

    static Map<String,Object> effectiveConfig(Plan plan,Input input) {
        var benchmark=new LinkedHashMap<>(input.document());
        var trace=new LinkedHashMap<>(input.document().containsKey("trace")?object(input.document(),"trace"):Map.<String,Object>of());
        trace.put("secondary_indexes",secondaryIndexes(input.document()));
        benchmark.put("trace",trace);
        return Map.of("runtime",plan.runtime(),"engine_settings",plan.engines().get(input.selection().engine()).settings(),
                "benchmark",benchmark,"mode",input.selection().mode(),"engine",input.selection().engine(),
                "selection",Map.of("name",input.selection().name(),"workloads",input.selection().workloads(),
                        "trace_directory",input.selection().directory().toString()));
    }

    /** Source options shared by both sysbench drivers; the primary key and every k index are always created. */
    static List<String> sysbenchOptions(Map<String,Object> n,String workload,boolean load) {
        var options=new ArrayList<>(List.of("--secondary=off","--create-secondary=on"));
        for(String key:List.of("tables","table-size","auto-inc","skip-trx","rand-seed","rand-type")) {
            Object value=n.get(key);options.add("--"+key+"="+(value instanceof Boolean flag?(flag?"on":"off"):value));
        }
        // Loading draws no skewed values; a run takes its distribution parameter from its own workload.
        if(!load&&object(object(n,"workloads"),workload).containsKey("rand-zipfian-exp"))
            options.add("--rand-zipfian-exp="+object(object(n,"workloads"),workload).get("rand-zipfian-exp"));
        if(!load)for(String key:List.of("point-selects","range-selects")) {
            Object value=object(object(n,"workloads"),workload).get(key);
            if(value!=null)options.add("--"+key+"="+(value instanceof Boolean flag?(flag?"on":"off"):value));
        }
        return options;
    }

    /** Every script shares oltp_common's prepare, so loading uses one fixed script. */
    static String sysbenchScript(Map<String,Object> n,String workload,boolean load) {
        return load?"oltp_read_write":string(object(object(n,"workloads"),workload),"script");
    }

    private static double seconds(long start){return (System.nanoTime()-start)/1e9;}
    /** Publishes a closed run, then discards its database; a failed publication keeps the database for diagnosis. */
    static <T> T publishThenDiscard(java.util.concurrent.Callable<T> publish,Path database,Map<String,Double> timings)throws Exception {
        long start=System.nanoTime();T manifest=publish.call();
        timings.put("publication_seconds",seconds(start));start=System.nanoTime();
        try{deleteTree(database);}
        catch(IOException failure){throw new IOException("Artifact published; closed database remains at "+database,failure);}
        timings.put("database_cleanup_seconds",seconds(start));
        return manifest;
    }
    /** Removes a disposable working tree, such as a closed engine's data directory. */
    static void deleteTree(Path root)throws IOException {
        try(var paths=Files.walk(root)){for(Path path:paths.sorted(java.util.Comparator.reverseOrder()).toList())Files.delete(path);}
    }
    /** One upstream client process; the caller owns its execution limit. */
    static void hybench(Input input,Path stage,boolean load,String phase,String url,
            Path stop,Duration timeout,NativeProcess.Check check)throws Exception {
        require(load == (phase == null),"HyBench data generation has no workload phase; execution requires one");
        Path nativeDirectory=input.output().resolve("native");Files.createDirectories(nativeDirectory);
        if(!load)HybenchInputs.requireRuntimeInputs(nativeDirectory.resolve("Data_"+string(input.nativeConfig(),"sf")),
                input.output().resolve("load/inputs.json"));
        var properties=new java.util.Properties();try(var source=Files.newInputStream(input.source().source().resolve("conf/pg.props"))){properties.load(source);}
        for(String key:new ArrayList<>(properties.stringPropertyNames()))if(key.startsWith("url")||key.startsWith("username")||key.startsWith("password")||key.startsWith("classname"))properties.remove(key);
        var n=input.nativeConfig();properties.setProperty("sf",string(n,"sf"));properties.setProperty("db","postgreSQL");
        Path parameters=nativeDirectory.resolve("parameters"),parameterFile=parameters.resolve("parameters.toml");
        String parameterText=new com.moandjiezana.toml.TomlWriter().write(Map.of(string(n,"sf"),input.parameters()));
        if(load) {
            Files.createDirectory(parameters);Files.writeString(parameterFile,parameterText,StandardOpenOption.CREATE_NEW);
        }else require(Files.readString(parameterFile).equals(parameterText),"HyBench effective parameters changed after load");
        properties.setProperty("url",url);properties.setProperty("url_ap",url);
        if(!load)properties.putAll(hybenchWorkload(input,phase));
        Path resolved=stage.resolve("resolved.props");try(var file=Files.newOutputStream(resolved,StandardOpenOption.CREATE_NEW)){properties.store(file,"Effective native HyBench configuration");}
        String cp=parameters+":"+input.build().resolve("target/classes")+":"+input.build().resolve("lib/*")+":"+NativeProcess.runtimeClasspath();
        var command=List.of(Path.of(System.getProperty("java.home"),"bin/java").toString(),"-Xmx512m","-cp",cp,Hybench.class.getName(),load?"generate":"run",resolved.toString(),input.build().resolve("conf/stmt_postgres.toml").toString(),stage.resolve("summary.json").toString());
        var result=NativeProcess.run(load?"generate":"run",command,stop==null?Map.of():Map.of("SIBENCH_BUDGET_STOP",stop.toString()),
                nativeDirectory,stage,timeout,check);
        require(result.exit()==0,"HyBench process failed: "+stage);
    }

    /** Shared upstream workload mapping; capture paths never override the client mix. */
    static java.util.Properties hybenchWorkload(Input input,String workload) {
        require(List.of("tp","xp").contains(workload),"Select one HyBench workload: tp or xp");
        require(input.selection().workloads().contains(workload),"HyBench stage is not selected: "+workload);
        var n=input.nativeConfig();var properties=new java.util.Properties();
        properties.setProperty("sibench.phase",workload);
        properties.setProperty("tpclient",Long.toString(positive(n,"clients")));
        properties.setProperty("apclient","0");
        properties.setProperty("xtpclient",Long.toString(positive(n,"xp_transaction_clients")));
        properties.setProperty("xapclient",Long.toString(integer(n,"xp_query_clients")));
        for(String phase:List.of("tp","xp"))properties.setProperty(phase+"RunMins",
                Long.toString(positive(object(n,"phase_duration_minutes"),phase)));
        return properties;
    }

    static void requireRows(Map<String,Long> expected,Map<String,Long> actual) throws IOException {
        if(!expected.equals(actual))throw new IOException("Native baseline row counts differ: expected "+expected+", actual "+actual);
    }

    private static void keys(Map<String,Object> map,Set<String> allowed){for(String key:map.keySet())require(allowed.contains(key),"Unsupported generation option: "+key);}
    private static void json(Path file,Object value)throws IOException {Files.writeString(file,new GsonBuilder().setPrettyPrinting().create().toJson(value),StandardOpenOption.CREATE_NEW);}
}
