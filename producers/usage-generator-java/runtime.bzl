"""Keep Spring Boot's per-JAR auto-configuration metadata on the runtime classpath."""
load("@rules_java//java/common:java_info.bzl", "JavaInfo")

def _runtime_impl(ctx):
    jars = ctx.attr.lib[JavaInfo].transitive_runtime_jars
    directory = ctx.actions.declare_directory(ctx.label.name)
    args = ctx.actions.args()
    args.add(directory.path)
    args.add_all(jars)
    ctx.actions.run_shell(
        inputs = jars,
        outputs = [directory],
        arguments = [args],
        command = """
set -eu
out="$1"
shift
mkdir -p "$out"
for jar in "$@"; do
    dest="$out/${jar##*/}"
    test ! -e "$dest" || { echo "duplicate runtime jar: $jar" >&2; exit 1; }
    cp "$jar" "$dest"
done
""",
    )
    return [DefaultInfo(files = depset([directory]))]

java_runtime_directory = rule(
    implementation = _runtime_impl,
    attrs = {"lib": attr.label(mandatory = True, providers = [JavaInfo])},
)
