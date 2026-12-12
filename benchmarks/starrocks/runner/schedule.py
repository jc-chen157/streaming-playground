"""A block shares its input across every arm and rotates the first arm."""


def schedule(variants, baseline, blocks):
    names = [baseline] + [name for name in variants if name != baseline]
    for index in range(blocks):
        first = index % len(names)
        for name in names[first:] + names[:first]:
            yield {"block": index + 1, "variant": name}
