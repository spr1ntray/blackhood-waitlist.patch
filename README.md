# BLACK

Soft Hub patch for [blackhood.xyz](https://www.blackhood.xyz).

## Install

```text
dist/blackhood-waitlist-1.2.0.softhub.zip
```

Soft Hub → Патчи → перетащить zip → Подготовить, если попросит.

## Actions

| Действие | Что делает |
|---|---|
| Записать в waitlist | Квесты + кошелёк по цепи Hub |
| WL-минт и демп | Ждёт WL, минтит, ордер первым в стакан |
| WL-минт и фикс | То же, ордер по фикс ETH |
| WL-минт и процент | То же, ордер с надбавкой |

## Build

```bash
python3 /Users/sprintray/codex_soft/soft-hub/scripts/build_plugin.py \
  blackhood-waitlist \
  dist/blackhood-waitlist-1.2.0.softhub.zip
```
