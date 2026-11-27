FROM alpine:3.24
RUN apk --no-cache add ca-certificates tzdata zsh jq tmux

RUN addgroup np && adduser -D -G np np
RUN touch ~np/.zshrc ~root/.zshrc; chown np:np ~np/.zshrc

WORKDIR /archiver
COPY dist/archiver /archiver/
ADD archive-continuously /archiver/

USER np

EXPOSE 5000

CMD ["/archiver/archiver"]
