# Set up the optional client in the project selected with --project.
using Pkg

registries = Pkg.Registry.reachable_registries()
if !any(r -> r.name == "General", registries)
    Pkg.Registry.add("General")
end
if !any(r -> r.name == "DarrylGamrothRegistry", registries)
    url = "https://github.com/DarrylGamroth/PackageRegistry.git"
    Pkg.Registry.add(Pkg.RegistrySpec(; url))
else
    Pkg.Registry.update("DarrylGamrothRegistry")
end
Pkg.add(PackageSpec(name = "VortexStreams", version = v"0.1.1"))
