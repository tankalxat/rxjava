# Custom RxJava

Собственная реализация реактивной библиотеки по типу RxJava.

Курсовая работа по дисциплине «Многопоточное и асинхронное программирование на Java».

## Требования

- Java 21+
- Maven 3.8+

## Сборка и запуск тестов

```bash
mvn clean compile
mvn test
```

## Структура проекта

```
src/main/java/com/rxjava/
├── core/
│   ├── Observable.java            — источник событий, фабричные методы и операторы
│   ├── Observer.java              — интерфейс получателя событий
│   ├── ObservableOnSubscribe.java — функциональный интерфейс для create()
│   ├── Emitter.java               — интерфейс эмиттера
│   ├── EmitterImpl.java           — потокобезопасная реализация эмиттера
│   ├── Disposable.java            — интерфейс отмены подписки
│   ├── DisposableImpl.java        — реализация на AtomicBoolean
│   └── CompositeDisposable.java   — групповая отмена подписок
└── schedulers/
    ├── Scheduler.java             — интерфейс планировщика
    ├── AbstractScheduler.java     — базовый класс с общей логикой
    ├── IOThreadScheduler.java     — CachedThreadPool для I/O-задач
    ├── ComputationScheduler.java  — FixedThreadPool для вычислений
    └── SingleThreadScheduler.java — SingleThreadExecutor

src/test/java/com/rxjava/
├── core/
│   ├── ObservableTest.java
│   ├── EmitterImplTest.java
│   └── DisposableTest.java
└── schedulers/
    └── SchedulerTest.java
```

## Архитектура

### Общая схема

```
Observable<T>  ──subscribe──▸  Observer<T>
    │                            ├── onNext(T)
    ├── create(emitter -> ...)   ├── onError(Throwable)
    ├── just(T...)               └── onComplete()
    ├── fromIterable(Iterable)
    └── empty() / error(Throwable)
```

Система построена на паттерне Observer. `Observable` — источник данных, `Observer` — получатель.
При вызове `subscribe()` создаётся `EmitterImpl`, который оборачивает `Observer` и обеспечивает контракт реактивного потока:
после терминального события (`onComplete` или `onError`) никакие элементы не доставляются.

### Паттерны проектирования

| Паттерн             | Где применяется                                  |
|---------------------|--------------------------------------------------|
| **Observer**        | Ядро: `Observable` → `Observer`                  |
| **Decorator**       | Каждый оператор оборачивает upstream Observable  |
| **Strategy**        | `Scheduler` — сменная стратегия выполнения       |
| **Template Method** | `AbstractScheduler` — общая логика планировщиков |
| **Composite**       | `CompositeDisposable` — группа подписок          |

### Поток данных

Данные движутся от source к observer:

```
source (create/just/fromIterable)
  → operator (map/filter/flatMap)
  → operator (...)
  → observer (onNext / onError / onComplete)
```

Подписка идёт в обратном направлении: вызов `subscribe()` на последнем операторе создаёт промежуточный `Observer`
и подписывается на upstream. Так формируется цепочка от observer до source. Когда source начинает эмитировать данные,
они проходят через каждый оператор сверху вниз.

### Компоненты

**Observer** — интерфейс получателя событий:
- `onNext(T)` — следующий элемент
- `onError(Throwable)` — ошибка, поток завершён
- `onComplete()` — штатное завершение

**Emitter** — расширяет `Disposable`, позволяет source проверять состояние подписки через `isDisposed()`
и прекращать эмиссию. `EmitterImpl` гарантирует контракт: после `onComplete`/`onError` никакие `onNext` не доставляются.
Реализовано через `AtomicBoolean done` и `compareAndSet`.

**Disposable / DisposableImpl** — механизм отмены подписки. `DisposableImpl` использует `AtomicBoolean`
для потокобезопасного переключения состояния.

**CompositeDisposable** — контейнер для нескольких `Disposable`. При вызове `dispose()` отменяет все подписки.
При добавлении в уже отменённый контейнер — новая подписка отменяется немедленно.

### Фабричные методы

| Метод                    | Описание                          |
|--------------------------|-----------------------------------|
| `create(emitter -> ...)` | Произвольный источник             |
| `just(T...)`             | Из фиксированного набора значений |
| `fromIterable(Iterable)` | Из коллекции                      |
| `empty()`                | Пустой поток, сразу `onComplete`  |
| `error(Throwable)`       | Поток с ошибкой                   |

### Операторы

| Оператор                                                | Описание                                                   |
|---------------------------------------------------------|------------------------------------------------------------|
| `map(Function<T,R>)`                                    | Преобразование каждого элемента                            |
| `filter(Predicate<T>)`                                  | Фильтрация по условию                                      |
| `flatMap(Function<T, Observable<R>>)`                   | Преобразование элемента в Observable и слияние результатов |
| `onErrorResumeNext(Function<Throwable, Observable<T>>)` | Переключение на резервный Observable при ошибке            |

Каждый оператор реализован как метод `Observable`, который возвращает новый `Observable`.
Внутри создаётся промежуточный `Observer`, который обрабатывает элементы и передаёт результат
downstream-эмиттеру. Исключения в операторах (mapper, predicate) перехватываются и доставляются в `onError`.

`flatMap` — наиболее сложный оператор. Для каждого входящего элемента создаётся inner Observable.
`AtomicInteger activeCount` отслеживает количество активных потоков (upstream + все inner).
`onComplete` вызывается только когда `activeCount` достигает 0. `AtomicBoolean error` гарантирует,
что ошибка доставляется ровно один раз.

## Schedulers

### Принцип работы

`Scheduler` — интерфейс с методами `execute(Runnable)` и `shutdown()`.
`AbstractScheduler` — базовый класс, реализующий общую логику: делегирование `ExecutorService`,
фабрика потоков с именованием.

Три конкретных планировщика отличаются только типом пула потоков:

| Scheduler               | Пул потоков               | Назначение                                                                                                                                                |
|-------------------------|---------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `IOThreadScheduler`     | `CachedThreadPool`        | I/O-задачи: сеть, файлы, БД. Потоки создаются по запросу, переиспользуются при простое. Подходит для задач, которые большую часть времени ожидают ответа. |
| `ComputationScheduler`  | `FixedThreadPool(N ядер)` | CPU-bound вычисления. Число потоков = число ядер процессора. Исключает лишние переключения контекста при вычислительных задачах.                          |
| `SingleThreadScheduler` | `SingleThreadExecutor`    | Последовательное выполнение. Гарантирует порядок. Аналог UI-потока — для задач, которые нельзя выполнять параллельно.                                     |

### subscribeOn и observeOn

**`subscribeOn(Scheduler)`** — определяет, в каком потоке выполняется source (эмиссия данных).
Работает по принципу: оборачивает вызов `upstream.subscribe()` в `scheduler.execute()`.
Действует первый `subscribeOn` в цепочке — он переносит всю подписку в свой поток.

**`observeOn(Scheduler)`** — определяет, в каком потоке observer получает данные.
Реализован через drain-loop:
1. `onNext`/`onError`/`onComplete` кладут действие в `ConcurrentLinkedQueue`
2. `AtomicInteger wip` (work-in-progress) считает количество элементов в очереди
3. Если `wip` был 0 — запускается drain-задача на планировщике
4. Drain-задача последовательно извлекает и выполняет действия из очереди

Это гарантирует порядок доставки и отсутствие конкурентного доступа к observer.
Каждый `observeOn` в цепочке переключает поток для downstream-операторов.

### Различия в применении

```
// I/O-задача: чтение из сети в IO-потоке, обработка в computation
Observable.create(emitter -> {
        String data = fetchFromNetwork();
        emitter.onNext(data);
        emitter.onComplete();
    })
    .subscribeOn(new IOThreadScheduler())
    .observeOn(new ComputationScheduler())
    .map(data -> parse(data))
    .subscribe(result -> handle(result));

// Последовательная обработка: все события в одном потоке
Observable.just(1, 2, 3)
    .observeOn(new SingleThreadScheduler())
    .subscribe(item -> updateUI(item));
```

### Потокобезопасность

| Компонент             | Механизм                                            | Назначение                                         |
|-----------------------|-----------------------------------------------------|----------------------------------------------------|
| `EmitterImpl`         | `AtomicBoolean done`                                | Гарантия однократности терминального события       |
| `DisposableImpl`      | `AtomicBoolean disposed`                            | Атомарная отмена подписки                          |
| `CompositeDisposable` | `CopyOnWriteArrayList` + `AtomicBoolean`            | Потокобезопасное добавление и групповая отмена     |
| `flatMap`             | `AtomicInteger activeCount` + `AtomicBoolean error` | Подсчёт inner-потоков, однократная доставка ошибки |
| `observeOn`           | `ConcurrentLinkedQueue` + `AtomicInteger wip`       | Drain-loop: порядок и потокобезопасность           |

## Примеры использования

### Создание и подписка

```java
// Из фиксированных значений
Observable.just(1, 2, 3).subscribe(
    item -> System.out.println("Получен: " + item),
    error -> System.err.println("Ошибка: " + error),
    () -> System.out.println("Завершено")
);

// Из коллекции
List<String> names = List.of("Алиса", "Боб", "Чарли");
Observable.fromIterable(names).subscribe(System.out::println);

// Произвольный источник
Observable.<String>create(emitter -> {
    emitter.onNext("Привет");
    emitter.onNext("Мир");
    emitter.onComplete();
}).subscribe(System.out::println);
```

### Операторы преобразования

```java
// map + filter
Observable.just(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
    .filter(x -> x % 2 == 0)
    .map(x -> x * x)
    .subscribe(System.out::println);
// 4, 16, 36, 64, 100

// flatMap — разворачивание вложенных потоков
Observable.just("Привет", "Мир")
    .flatMap(word -> Observable.just(word.toUpperCase(), word.toLowerCase()))
    .subscribe(System.out::println);
// ПРИВЕТ, привет, МИР, мир
```

### Обработка ошибок

```java
// Ошибка в операторе — перехватывается автоматически
Observable.just(1, 2, 0, 4)
    .map(x -> 10 / x)
    .subscribe(
        System.out::println,
        err -> System.err.println("Перехвачено: " + err.getMessage())
    );
// 10, 5, Перехвачено: / by zero

// Переключение на резервный поток при ошибке
Observable.<Integer>create(emitter -> {
        emitter.onNext(1);
        emitter.onError(new RuntimeException("сбой"));
    })
    .onErrorResumeNext(t -> Observable.just(99))
    .subscribe(System.out::println);
// 1, 99
```

### Управление потоками

```java
IOThreadScheduler ioScheduler = new IOThreadScheduler();
SingleThreadScheduler uiScheduler = new SingleThreadScheduler();

Observable.<String>create(emitter -> {
        // Выполняется в IO-потоке (RxIO-1)
        String data = readFile("data.txt");
        emitter.onNext(data);
        emitter.onComplete();
    })
    .subscribeOn(ioScheduler)
    .observeOn(uiScheduler)
    .map(String::toUpperCase)
    .subscribe(result -> {
        // Обработка в UI-потоке (RxSingle-1)
        System.out.println(result);
    });

// Не забываем завершить планировщики
ioScheduler.shutdown();
uiScheduler.shutdown();
```

### Отмена подписки

```java
// Одиночная отмена
Disposable d = Observable.just(1, 2, 3).subscribe(System.out::println);
d.dispose();
d.isDisposed(); // true

// Групповая отмена
CompositeDisposable composite = new CompositeDisposable();
composite.add(observable1.subscribe(System.out::println));
composite.add(observable2.subscribe(System.out::println));
composite.dispose(); // отменяет обе подписки
```

## Тестирование

Тесты написаны на JUnit 5.

### Тестовые сценарии

**ObservableTest** (25 тестов) — покрывает все фабричные методы (`just`, `fromIterable`, `empty`, `error`, `create`),
все перегрузки `subscribe`, отмену подписки через `dispose`, все операторы (`map`, `filter`, `flatMap`,
`onErrorResumeNext`), обработку ошибок в каждом операторе, цепочки из нескольких операторов.

**EmitterImplTest** (8 тестов) — проверяет контракт эмиттера: доставку элементов через `onNext`,
блокировку `onNext` после `onComplete` и `onError`, автоматический `dispose` при терминальном событии,
игнорирование событий после `dispose`, идемпотентность `onComplete`, невозможность `onError` после `onComplete`.

**DisposableTest** (7 тестов) — проверяет `DisposableImpl` (начальное состояние, переключение, идемпотентность)
и `CompositeDisposable` (групповая отмена, добавление после dispose, подсчёт размера).

**SchedulerTest** (10 тестов) — проверяет каждый планировщик: выполнение задачи и именование потоков
(`RxIO-`, `RxComputation-`, `RxSingle-`), последовательность и однопоточность `SingleThreadScheduler`,
переключение потока через `subscribeOn` и `observeOn`, сохранение порядка в `observeOn`,
совместную работу `subscribeOn` + `observeOn`, отказ в выполнении после `shutdown`.

### Подход к многопоточному тестированию

Многопоточные тесты используют `CountDownLatch` для ожидания завершения асинхронных операций
с таймаутом 2 секунды. `AtomicReference` используется для передачи данных из потока планировщика
обратно в тестовый поток. `Collections.synchronizedList` — для потокобезопасного сбора результатов.
Все планировщики корректно завершаются в `@AfterEach` через `shutdown()`.

```bash
mvn test
```
