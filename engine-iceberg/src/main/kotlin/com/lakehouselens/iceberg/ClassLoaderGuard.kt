package com.lakehouselens.iceberg

/**
 * Ensures Iceberg, Avro, and AWS/ServiceLoader reflection lookups resolve classes from
 * the plugin's own [ClassLoader] instead of the host IDE/application thread context classloader.
 */
inline fun <T> withContextClassLoader(
    classLoader: ClassLoader = ClassLoaderGuardAnchor::class.java.classLoader,
    block: () -> T,
): T {
    val thread = Thread.currentThread()
    val previous = thread.contextClassLoader
    if (previous === classLoader) {
        return block()
    }
    thread.contextClassLoader = classLoader
    return try {
        block()
    } finally {
        thread.contextClassLoader = previous
    }
}

@PublishedApi
internal object ClassLoaderGuardAnchor
