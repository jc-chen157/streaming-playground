"""JUnit 5 runner shared by the usage applications."""

load("@rules_java//java:defs.bzl", "java_test")

def usage_test(name, srcs, test_class, deps):
    java_test(
        name = name,
        srcs = srcs,
        main_class = "org.junit.platform.console.ConsoleLauncher",
        use_testrunner = False,
        args = ["execute", "--fail-if-no-tests", "--select-class", test_class],
        deps = deps + ["@maven//:org_junit_platform_junit_platform_console_standalone"],
    )
