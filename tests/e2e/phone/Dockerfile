# What the phone app's own tests need besides Nullion: the meeting server as Cloudflare runs it.
ARG BASE=nullion-e2e:v0140
FROM ${BASE}
RUN curl -fsSL https://nodejs.org/dist/v22.22.1/node-v22.22.1-linux-$(dpkg --print-architecture | sed 's/amd64/x64/').tar.gz | tar xz -C /opt \
    && ln -s /opt/node-v22.22.1-* /opt/node
ENV PATH=/opt/node/bin:$PATH WRANGLER_SEND_METRICS=false
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends ffmpeg >/dev/null && rm -rf /var/lib/apt/lists/*
RUN npm install -g wrangler@4.177.0
COPY pyproject.toml /tmp/pyproject.toml
RUN python -c "import tomllib; p = tomllib.load(open('/tmp/pyproject.toml', 'rb'))['project']; print(*p['dependencies'], *p['optional-dependencies']['test'], sep='\n')" > /tmp/needed.txt \
    && python -m pip install --no-cache-dir -r /tmp/needed.txt
