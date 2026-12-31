//! Consolidated integration test binary for `vertebra-storage`.

use bytes::Bytes;

mod checksums;
mod engine;
mod gcs;
mod multipart;
mod oci;
mod signing;

/// RSA-2048 PKCS#8 test key shared by OCI Cavage signing tests.
const TEST_OCI_RSA_PEM: &str = concat!(
    "-----BEGIN PRIVATE KEY-----\n",
    "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDJTl8KiBfisWRw\n",
    "nP4tfbLiOa0io1rTfTen2IIYQgek3ET1isNNTWqeWSaD8mzOrVlLZlAaDZopzq4Z\n",
    "jzLNq9uwIDWPuCzZIVMIAGDpcI+cAuofDs9FGRh3x5fO78Z0ch4tfwAh3SZpcu4P\n",
    "LqPpU1FwvhfHftK5UdM0LHW57xhPPzu+lfVuBH8fRULmrqQJvDpcwb0QZtHCTs/z\n",
    "VWbLGhl1XCLUEI/95CnOVctJHeckgJL5chUXxDoXpZGyFfv8qz832BgO3LN7Hnn1\n",
    "w9gLsidb94Bmq/kA49esiXDECgcBSRgZmpYSOZOwibU9RI3nFtNGb6IpGiXhiqI9\n",
    "ci5V3jtFAgMBAAECggEAAN/7ltGaSqh3xdB5tUlUQiEjhMQTGTHm+N2tuCA4FH8k\n",
    "zL4XILBbjhAAgB2uQNvrY290Frm94gA2s5s2CpRGiTdT4pWABoGRTz1HE5r6sJls\n",
    "v7SLgn96ekW+i2DCW9gMZOXOhDw3F/9/q3yXWwzjjKyhyFpLSQNVnBXqb5m1lwXy\n",
    "M9Eej90qFDr3Or+Y+Met0LEvt3E+tYuPjVlLTmQFjZOTCB/Kqudq3mkUG8G9cV6Y\n",
    "YNN+RXjsHj7xsL3Rp+V6vua3B3hWjSnsqpl1u0CD0fBDOrbie2yCmK4n7C/0Hi7H\n",
    "wwZoSGXR+y0hdMEXuZXX0iXjv3pFBvr7+RQwxWggAQKBgQDo8f2xFAUIUVH7t6Rm\n",
    "nSN2XbVqOl2vdR47yoYS5HOxjgQtmgMqHQ4eusVIVirSStyGMs49ZtVGiL4cYqxs\n",
    "vECXDHyiL3dPCcSS8MkzYcGv5QjXsuQLHvp4my2REWNB9RVCADslTIetMEFoFm0T\n",
    "GvQz+RMvyJoGZl26mchwFGldRQKBgQDdOsGlqtjSc+TQ5q5YtZ0+phIzPZ1usbN4\n",
    "qdjEYp5SCGNU2/AFayqKSPgD/ulMtdiXzA2qK4I9h5xmRE/A/FJVhW66S29+6CAP\n",
    "/EGtfAYdFozsaZpjxCpYszagGVBnvViv9Y4KWUeyhN1lwfkbTLZ0jIiICt4Vp3Ci\n",
    "5k6Vp2RGAQKBgA/6IQtXMy0p3rSkGNuM5ZTFwp6hmDFjmApDzsRW9PR1qCW0jYkC\n",
    "6ygCaWuXtWItDkkKDQk7F1+6G0f5IJhopQl3Ksk49jbulZP6feJPTyiQTfX1aBy3\n",
    "KDjDc/GiPquUcrvPJj9dq2Seja3k8+A+lgdGiyFY4e+Ub9NPnubJD5z9AoGBALeA\n",
    "2kmpykne2eixv+JTWwgxRp18OU8tVTn8YJKdXsear5IfERvdhZ7I4fimhCweFnfr\n",
    "SVZi2phhGUj21tS0NzM7B9q9YdF5h8barjvRyVxtbR1YhzjD6YBDv0bTWI+ETsE9\n",
    "xMEuxzr73I1gdVnAqwNH4qQ9p3N8vQBSWtLl01YBAoGBAND7MuyVNdG+9pGItdFt\n",
    "k9pz3Vc9t+8Fn31K9HldC9ejmnBapfkgwLdJemLQaqAs6tkbG2ajlCqv7Y4ZAARc\n",
    "qkcDJbfy9jP/h7kvb/UNP21SxDscrKTAczxEm7PiTk3HPNOwx3/N6tPc+5HhR8LR\n",
    "8OwWavCVE6HreFLFfrEAgSgF\n",
    "-----END PRIVATE KEY-----\n"
);

#[derive(Debug, Default)]
struct UploadProbes {
    parts: std::sync::atomic::AtomicUsize,
    completes: std::sync::atomic::AtomicUsize,
    aborts: std::sync::atomic::AtomicUsize,
    fail_parts: std::sync::atomic::AtomicBool,
    fail_complete: std::sync::atomic::AtomicBool,
    part_sizes: std::sync::Mutex<Vec<usize>>,
}

#[derive(Debug)]
struct CountingUpload {
    inner: Box<dyn object_store::MultipartUpload>,
    probes: std::sync::Arc<UploadProbes>,
}

fn injected_failure(what: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "CountingStore",
        source: format!("injected {what} failure").into(),
    }
}

#[async_trait::async_trait]
impl object_store::MultipartUpload for CountingUpload {
    fn put_part(
        &mut self,
        data: object_store::PutPayload,
    ) -> futures_util::future::BoxFuture<'static, object_store::Result<()>> {
        use std::sync::atomic::Ordering;
        self.probes.parts.fetch_add(1, Ordering::SeqCst);
        self.probes
            .part_sizes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(data.content_length());
        if self.probes.fail_parts.load(Ordering::SeqCst) {
            return Box::pin(async { Err(injected_failure("part")) });
        }
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
        use std::sync::atomic::Ordering;
        self.probes.completes.fetch_add(1, Ordering::SeqCst);
        if self.probes.fail_complete.load(Ordering::SeqCst) {
            return Err(injected_failure("complete"));
        }
        self.inner.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.probes
            .aborts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.abort().await
    }
}

#[derive(Debug)]
struct CountingStore {
    inner: object_store::memory::InMemory,
    put_calls: std::sync::atomic::AtomicUsize,
    multipart_calls: std::sync::atomic::AtomicUsize,
    get_in_flight: std::sync::atomic::AtomicUsize,
    get_max_in_flight: std::sync::atomic::AtomicUsize,
    get_ok: std::sync::atomic::AtomicUsize,
    get_delay: std::time::Duration,
    stream_stall: std::time::Duration,
    uploads: std::sync::Arc<UploadProbes>,
}

impl CountingStore {
    fn new(get_delay: std::time::Duration) -> Self {
        Self {
            inner: object_store::memory::InMemory::new(),
            put_calls: std::sync::atomic::AtomicUsize::new(0),
            multipart_calls: std::sync::atomic::AtomicUsize::new(0),
            get_in_flight: std::sync::atomic::AtomicUsize::new(0),
            get_max_in_flight: std::sync::atomic::AtomicUsize::new(0),
            get_ok: std::sync::atomic::AtomicUsize::new(0),
            get_delay,
            stream_stall: std::time::Duration::ZERO,
            uploads: std::sync::Arc::new(UploadProbes::default()),
        }
    }

    /// Deliver each object's first chunk, then stall the body stream for `stall`.
    fn with_stream_stall(mut self, stall: std::time::Duration) -> Self {
        self.stream_stall = stall;
        self
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.put_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.multipart_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(CountingUpload {
            inner,
            probes: std::sync::Arc::clone(&self.uploads),
        }))
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let now = self
            .get_in_flight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.get_max_in_flight
            .fetch_max(now, std::sync::atomic::Ordering::SeqCst);
        if !self.get_delay.is_zero() {
            tokio::time::sleep(self.get_delay).await;
        }
        let result = self.inner.get_opts(location, options).await;
        self.get_in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        let mut result = result?;
        self.get_ok
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if !self.stream_stall.is_zero()
            && let object_store::GetResultPayload::Stream(body) = result.payload
        {
            use futures_util::StreamExt;
            let stall = self.stream_stall;
            let tail = futures_util::stream::once(async move {
                tokio::time::sleep(stall).await;
                Ok(Bytes::new())
            });
            result.payload = object_store::GetResultPayload::Stream(body.chain(tail).boxed());
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn patterned_payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| ((i as u64 * 31 + u64::from(seed)) % 251) as u8)
        .collect()
}

fn leftover_part_files(dir: &std::path::Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".part"))
            {
                found.push(path.display().to_string());
            }
        }
    }
    found
}

fn percent_decode_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 3 <= bytes.len()
            && let Ok(v) = u8::from_str_radix(&raw[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
