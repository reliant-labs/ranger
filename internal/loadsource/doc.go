package loadsource

//forge:lint-disable-next-line forge-exclude-contract-multi-impl: strategy registry — Register takes a Factory (the Source is built per job from its parameters), so the Register…(Source) exemption cannot apply
//forge:lint-disable-next-line forge-exclude-contract-outbound-io: the one outbound call is the prometheus source's query, made with the instrumented *http.Client injected through Env; the registry has no single New(Deps) to bind
//forge:exclude-contract: strategy registry — one factory per load source, selected by name from JobSpec.load_source
