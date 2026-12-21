package com.superior.datatunnel.cli;

import java.nio.file.*;
import java.util.*;

public class PluginProbe {
    public static void main(String[] args) throws Exception {
        Path base=Path.of(args[0]);
        var release=Request.read(Path.of(args[1]));
        try(var old=new PluginStore(base,release);var writer=new PluginStore(base,release)){
            if(args.length==3){
                writer.access(List.of("activate","hive",args[2]));
                return;
            }
            for(int i=2;i<4;i++) writer.access(List.of("install",args[i]));
            String first="5.0.0-SNAPSHOT",second="1.0.0";
            writer.access(List.of("verify","hive",second));
            writer.access(List.of("activate","hive",first));
            old.access(List.of());
            writer.beforeSwitch=()->{throw new java.io.UncheckedIOException(new java.io.IOException());};
            try{writer.access(List.of("activate","hive",second));throw new AssertionError();}
            catch(java.io.UncheckedIOException expected){}
            if(!writer.access(List.of("versions","hive")).get("current").asText().equals(first))throw new AssertionError();
            writer.beforeSwitch=()->{};
            var cmd=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin/java").toString(),
                    "-cp",System.getProperty("java.class.path"),PluginProbe.class.getName(),args[0],args[1],second);
            var a=cmd.start();var b=cmd.start();
            if((a.waitFor()==0)==(b.waitFor()==0))throw new AssertionError();
            try(var next=new PluginStore(base,release)){
                next.access(List.of());
                if(!next.selected.get("hive").endsWith(second)||!old.selected.get("hive").endsWith(first))throw new AssertionError();
                try{writer.access(List.of("remove","hive",first));throw new AssertionError();}
                catch(java.nio.channels.OverlappingFileLockException expected){}
            }
            writer.access(List.of("rollback","hive"));
            writer.access(List.of("remove","hive",second));
            for(int i=4;i<args.length;i++){
                try{writer.access(List.of("install",args[i]));throw new AssertionError();}
                catch(java.io.IOException expected){}
            }
            System.out.println(writer.access(List.of("versions","hive")));
        }
    }
}
