package com.linbit.linstor.dbdrivers.k8s;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.logging.ErrorReporter;

import java.net.HttpURLConnection;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.KubernetesResourceList;
import io.fabric8.kubernetes.api.model.StatusDetails;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.Resource;


/**
 * A client that caches everything.
 * This client assumes that for as long as it is running, it is the *only* client making changes. This is true for
 * the LINSTOR internal resources, so it is safe to use this.
 *
 * @param <T> The Kubernetes resource type.
 * @param <L> The list variant of the Kubernetes resource type.
 * @param <R> The resource operations.
 */
public class K8sCachingClient<T extends HasMetadata, L extends KubernetesResourceList<T>, R extends Resource<T>> implements K8sResourceClient<T>
{
    private final ErrorReporter errorReporter;
    private final MixedOperation<T, L, R> client;
    private final ConcurrentHashMap<String, T> cache;

    public K8sCachingClient(ErrorReporter errorReporterRef, MixedOperation<T, L, R> clientRef)
    {
        errorReporter = errorReporterRef;
        client = clientRef;
        cache = new ConcurrentHashMap<>();

        for (T item : client.list().getItems())
        {
            cache.put(item.getMetadata().getName(), item);
        }
    }

    @Override
    public List<T> list()
    {
        return new ArrayList<>(cache.values());
    }

    @Override
    public T create(T item)
    {
        @Nullable T updated;
        try
        {
            updated = client.create(item);
        }
        catch (KubernetesClientException exc)
        {
            /*
             * The HTTP client retries a POST after a 5xx or a dropped connection, so a create that the apiserver
             * already persisted comes back as 409. Since we are the only writer, the existing object is ours.
             */
            if (exc.getCode() != HttpURLConnection.HTTP_CONFLICT)
            {
                throw exc;
            }
            @Nullable T live = client.withName(item.getMetadata().getName()).get();
            if (live == null)
            {
                throw exc;
            }
            errorReporter.logWarning(
                "Kubernetes resource %s/%s already exists; updating local resourceVersion from %s to live version %s",
                item.getKind(),
                item.getMetadata().getName(),
                item.getMetadata().getResourceVersion(),
                live.getMetadata().getResourceVersion()
            );
            item.getMetadata().setResourceVersion(live.getMetadata().getResourceVersion());
            updated = client.replace(item);
        }
        cache.put(updated.getMetadata().getName(), updated);
        return updated;
    }

    @Override
    public T replace(T item)
    {
        T updated = client.replace(item);
        cache.put(updated.getMetadata().getName(), updated);
        return updated;
    }

    @Override
    public List<StatusDetails> delete()
    {
        List<StatusDetails> deleted = client.delete();
        cache.clear();
        return deleted;
    }

    @SuppressWarnings("unchecked")
    @Override
    public List<StatusDetails> delete(T item)
    {
        List<StatusDetails> deleted = client.delete(item);
        cache.remove(item.getMetadata().getName());
        return deleted;
    }

    @Override
    public List<StatusDetails> delete(String name)
    {
        List<StatusDetails> deleted = client.withName(name).delete();
        cache.remove(name);
        return deleted;
    }

    @SuppressWarnings("unchecked")
    @Override
    public T createOrReplace(T item)
    {
        T updated = client.createOrReplace(item);
        cache.put(updated.getMetadata().getName(), updated);
        return updated;
    }

    @Override
    public @Nullable T get(String name)
    {
        return cache.get(name);
    }
}
