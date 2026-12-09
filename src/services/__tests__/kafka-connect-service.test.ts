import { AxiosError, AxiosHeaders, type AxiosInstance } from 'axios';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { KafkaConnectService } from '../kafka-connect-service.js';
import { CONNECTOR_STATE } from '../../config/constants.js';
import { logger } from '../../logger/logger.js';
import type { ConnectorStatus } from '../../types.js';

logger.level = 'silent';

const runningStatus = (taskStates: string[] = [CONNECTOR_STATE.RUNNING]): ConnectorStatus => ({
  connector: { state: CONNECTOR_STATE.RUNNING },
  tasks: taskStates.map((state, id) => ({ id, state })),
});

const pausedStatus = (): ConnectorStatus => ({
  connector: { state: CONNECTOR_STATE.PAUSED },
  tasks: [{ id: 0, state: CONNECTOR_STATE.PAUSED }],
});

const failedTaskStatus = (): ConnectorStatus => ({
  connector: { state: CONNECTOR_STATE.RUNNING },
  tasks: [
    {
      id: 0,
      state: CONNECTOR_STATE.FAILED,
      trace: 'org.postgresql.util.PSQLException: FATAL: password authentication failed\n\tat ...',
    },
  ],
});

/** An axios error carrying an HTTP status, like the ones axios throws for a 4xx/5xx answer. */
const httpError = (status: number, data: unknown = { message: 'error' }): AxiosError =>
  new AxiosError(`Request failed with status code ${status}`, 'ERR_BAD_REQUEST', undefined, undefined, {
    status,
    statusText: '',
    data,
    headers: {},
    config: { headers: new AxiosHeaders() },
  });

const fakeHttp = () => {
  const get = vi.fn();
  const post = vi.fn();
  const put = vi.fn();
  const del = vi.fn();
  return { client: { get, post, put, delete: del } as unknown as AxiosInstance, get, post, put, delete: del };
};

/** Feeds `getConnectorStatus` a scripted sequence of statuses and counts the polls. */
const scriptStatuses = (service: KafkaConnectService, statuses: Array<ConnectorStatus | null>): string[] => {
  const polls: string[] = [];
  service.getConnectorStatus = async (name: string) => {
    polls.push(name);
    return statuses[Math.min(polls.length - 1, statuses.length - 1)];
  };
  return polls;
};

describe('KafkaConnectService', () => {
  let service: KafkaConnectService;
  let http: ReturnType<typeof fakeHttp>;

  beforeEach(() => {
    http = fakeHttp();
    service = new KafkaConnectService({
      kafkaConnectUrl: 'http://kafka-connect.invalid:8083',
      httpClient: http.client,
    });
  });

  it('builds its own axios client against the URL when none is given', () => {
    const actual = new KafkaConnectService({ kafkaConnectUrl: 'http://connect:8083' });

    expect(actual.httpClient.defaults.baseURL).toBe('http://connect:8083');
    expect(actual.httpClient.defaults.timeout).toBe(30_000);
  });

  it('switches the logger to debug when asked', () => {
    new KafkaConnectService({ kafkaConnectUrl: 'x', debug: true, httpClient: http.client });

    expect(logger.level).toBe('debug');
    logger.level = 'silent';
  });

  describe('REST calls', () => {
    it('lists connectors, an empty body meaning none', async () => {
      http.get.mockResolvedValueOnce({ data: ['a', 'b'] }).mockResolvedValueOnce({ data: undefined });

      expect(await service.getExistingConnectors()).toEqual(['a', 'b']);
      expect(await service.getExistingConnectors()).toEqual([]);
      expect(http.get).toHaveBeenCalledWith('/connectors');
    });

    it('propagates a failure to list connectors', async () => {
      http.get.mockRejectedValue(new Error('ECONNREFUSED'));

      await expect(service.getExistingConnectors()).rejects.toThrow('ECONNREFUSED');
    });

    it('returns null for the status and config of a connector that does not exist', async () => {
      http.get.mockRejectedValue(httpError(404));

      expect(await service.getConnectorStatus('gone')).toBeNull();
      expect(await service.getConnectorConfig('gone')).toBeNull();
    });

    it('propagates other status and config failures', async () => {
      http.get.mockRejectedValue(httpError(500));

      await expect(service.getConnectorStatus('c')).rejects.toThrow('500');
      await expect(service.getConnectorConfig('c')).rejects.toThrow('500');
      await expect(service.getConnectorDetails('c')).rejects.toThrow('500');
    });

    it('reads status and config together, URL-encoding the name', async () => {
      http.get.mockImplementation(async (url: string) =>
        url.endsWith('/status') ? { data: runningStatus() } : { data: { 'tasks.max': '1' } },
      );

      const actual = await service.getConnectorDetails('a b');

      expect(actual).toEqual({ name: 'a b', status: runningStatus(), config: { 'tasks.max': '1' } });
      expect(http.get).toHaveBeenCalledWith('/connectors/a%20b/status');
    });

    it('creates a connector with only name and config', async () => {
      http.post.mockResolvedValue({ data: { name: 'c' } });
      const inputDefinition = { name: 'c', config: { a: '1' }, extra: 'x' };

      const actual = await service.createConnector(inputDefinition);

      expect(actual).toEqual({ name: 'c' });
      expect(http.post).toHaveBeenCalledWith('/connectors', { name: 'c', config: { a: '1' } });
    });

    it('propagates a rejected creation, with or without a response body', async () => {
      http.post
        .mockRejectedValueOnce(httpError(400, { message: 'bad config' }))
        .mockRejectedValueOnce(new Error('down'));

      await expect(service.createConnector({ name: 'c', config: {} })).rejects.toThrow('400');
      await expect(service.createConnector({ name: 'c', config: {} })).rejects.toThrow('down');
    });

    it('updates with the config object whether given a definition or bare properties', async () => {
      http.put.mockResolvedValue({ data: {} });

      await service.updateConnector('c', { name: 'c', config: { a: '1' } });
      await service.updateConnector('c', { b: '2' });

      expect(http.put).toHaveBeenNthCalledWith(1, '/connectors/c/config', { a: '1' });
      expect(http.put).toHaveBeenNthCalledWith(2, '/connectors/c/config', { b: '2' });
    });

    it('propagates a rejected update', async () => {
      http.put.mockRejectedValueOnce(httpError(409)).mockRejectedValueOnce(new Error('down'));

      await expect(service.updateConnector('c', { a: '1' })).rejects.toThrow('409');
      await expect(service.updateConnector('c', { a: '1' })).rejects.toThrow('down');
    });

    it('treats deleting a missing connector as done and propagates other failures', async () => {
      http.delete.mockResolvedValueOnce({}).mockRejectedValueOnce(httpError(404)).mockRejectedValueOnce(httpError(500));

      expect(await service.deleteConnector('c')).toBe(true);
      expect(await service.deleteConnector('c')).toBe(true);
      await expect(service.deleteConnector('c')).rejects.toThrow('500');
    });

    it('restarts, pauses and resumes', async () => {
      http.post.mockResolvedValue({});
      http.put.mockResolvedValue({});

      expect(await service.restartConnector('c')).toBe(true);
      expect(await service.pauseConnector('c')).toBe(true);
      expect(await service.resumeConnector('c')).toBe(true);
      expect(http.post).toHaveBeenCalledWith('/connectors/c/restart');
      expect(http.put).toHaveBeenCalledWith('/connectors/c/pause');
      expect(http.put).toHaveBeenCalledWith('/connectors/c/resume');
    });

    it('propagates restart, pause and resume failures', async () => {
      http.post.mockRejectedValue(new Error('boom'));
      http.put.mockRejectedValue(new Error('boom'));

      await expect(service.restartConnector('c')).rejects.toThrow('boom');
      await expect(service.pauseConnector('c')).rejects.toThrow('boom');
      await expect(service.resumeConnector('c')).rejects.toThrow('boom');
    });

    it('collects every status, recording the ones that fail', async () => {
      vi.useFakeTimers();
      http.get.mockImplementation(async (url: string) => {
        if (url === '/connectors') return { data: ['ok', 'bad'] };
        if (url.includes('/bad/')) throw httpError(500);
        return { data: runningStatus() };
      });

      const pending = service.getAllConnectorsStatus();
      await vi.runAllTimersAsync();
      const actual = await pending;
      vi.useRealTimers();

      expect(actual).toEqual({ ok: runningStatus(), bad: { error: 'Request failed with status code 500' } });
    });

    it('propagates a failure to list connectors when collecting statuses', async () => {
      http.get.mockRejectedValue(new Error('down'));

      await expect(service.getAllConnectorsStatus()).rejects.toThrow('down');
    });

    it('reports the health of the REST API', async () => {
      http.get
        .mockResolvedValueOnce({ status: 200 })
        .mockResolvedValueOnce({ status: 503 })
        .mockRejectedValueOnce(new Error('down'));

      expect(await service.isKafkaConnectHealthy()).toBe(true);
      expect(await service.isKafkaConnectHealthy()).toBe(false);
      expect(await service.isKafkaConnectHealthy()).toBe(false);
    });
  });

  describe('isConnectorInState', () => {
    it('is true only when the connector and every task report the state', () => {
      expect(service.isConnectorInState(runningStatus(), CONNECTOR_STATE.RUNNING)).toBe(true);
      expect(
        service.isConnectorInState(
          runningStatus([CONNECTOR_STATE.RUNNING, CONNECTOR_STATE.RUNNING]),
          CONNECTOR_STATE.RUNNING,
        ),
      ).toBe(true);
      expect(service.isConnectorInState(pausedStatus(), CONNECTOR_STATE.PAUSED)).toBe(true);
    });

    it('is false when a task is not in the state, even though the connector is', () => {
      expect(service.isConnectorInState(failedTaskStatus(), CONNECTOR_STATE.RUNNING)).toBe(false);
      expect(
        service.isConnectorInState(runningStatus([CONNECTOR_STATE.RUNNING, 'UNASSIGNED']), CONNECTOR_STATE.RUNNING),
      ).toBe(false);
    });

    it('is false when the connector has no tasks yet, or no status at all', () => {
      expect(service.isConnectorInState(runningStatus([]), CONNECTOR_STATE.RUNNING)).toBe(false);
      expect(
        service.isConnectorInState({ connector: { state: CONNECTOR_STATE.RUNNING } }, CONNECTOR_STATE.RUNNING),
      ).toBe(false);
      expect(service.isConnectorInState(null, CONNECTOR_STATE.RUNNING)).toBe(false);
      expect(service.isConnectorInState(undefined, CONNECTOR_STATE.RUNNING)).toBe(false);
    });
  });

  describe('hasConnectorFailed', () => {
    it('is true when the connector or any task is FAILED', () => {
      expect(service.hasConnectorFailed({ connector: { state: CONNECTOR_STATE.FAILED }, tasks: [] })).toBe(true);
      expect(service.hasConnectorFailed(failedTaskStatus())).toBe(true);
    });

    it('is false for a running, paused or missing status', () => {
      expect(service.hasConnectorFailed(runningStatus())).toBe(false);
      expect(service.hasConnectorFailed(pausedStatus())).toBe(false);
      expect(service.hasConnectorFailed(null)).toBe(false);
    });
  });

  describe('describeConnectorState and extractFailureTrace', () => {
    it('renders the connector state and every task state', () => {
      expect(service.describeConnectorState(runningStatus([CONNECTOR_STATE.RUNNING, CONNECTOR_STATE.FAILED]))).toBe(
        'connector=RUNNING tasks=[0:RUNNING, 1:FAILED]',
      );
      expect(service.describeConnectorState(runningStatus([]))).toBe('connector=RUNNING tasks=[]');
      expect(service.describeConnectorState(null)).toBe('connector=UNKNOWN tasks=[]');
    });

    it('returns the first line of the connector or failed-task trace', () => {
      expect(service.extractFailureTrace(failedTaskStatus())).toBe(
        'org.postgresql.util.PSQLException: FATAL: password authentication failed',
      );
      expect(service.extractFailureTrace({ connector: { state: 'FAILED', trace: 'top\nmore' } })).toBe('top');
      expect(service.extractFailureTrace(runningStatus())).toBe('no trace');
    });
  });

  describe('waitForConnectorState', () => {
    it('resolves true once the connector and its tasks are in the desired state', async () => {
      const polls = scriptStatuses(service, [runningStatus()]);

      const actual = await service.waitForConnectorState('c1', CONNECTOR_STATE.RUNNING, 1000, 1);

      expect(actual).toBe(true);
      expect(polls).toEqual(['c1']);
    });

    it('keeps polling while the tasks have not been assigned yet', async () => {
      const polls = scriptStatuses(service, [runningStatus([]), runningStatus([]), runningStatus()]);

      const actual = await service.waitForConnectorState('c1', CONNECTOR_STATE.RUNNING, 1000, 1);

      expect(actual).toBe(true);
      expect(polls).toHaveLength(3);
    });

    it('resolves false immediately when a task has FAILED instead of waiting for the timeout', async () => {
      const polls = scriptStatuses(service, [failedTaskStatus()]);
      const startedAt = Date.now();

      const actual = await service.waitForConnectorState('c1', CONNECTOR_STATE.RUNNING, 30000, 1);

      expect(actual).toBe(false);
      expect(polls).toHaveLength(1);
      expect(Date.now() - startedAt).toBeLessThan(1000);
    });

    it('resolves false immediately when the connector itself has FAILED', async () => {
      scriptStatuses(service, [{ connector: { state: CONNECTOR_STATE.FAILED, trace: 'boom' }, tasks: [] }]);

      expect(await service.waitForConnectorState('c1', CONNECTOR_STATE.RUNNING, 30000, 1)).toBe(false);
    });

    it('resolves false on timeout when the desired state is never reached', async () => {
      scriptStatuses(service, [pausedStatus()]);

      expect(await service.waitForConnectorState('c1', CONNECTOR_STATE.RUNNING, 20, 1)).toBe(false);
    });

    it('keeps polling through a status lookup error', async () => {
      let calls = 0;
      service.getConnectorStatus = async () => {
        calls += 1;
        if (calls === 1) throw new Error('ECONNRESET');
        return runningStatus();
      };

      expect(await service.waitForConnectorState('c1', CONNECTOR_STATE.RUNNING, 1000, 1)).toBe(true);
    });
  });

  describe('waitForConnectorsState', () => {
    it('reports every connector that reached the state and each straggler with its last known state', async () => {
      const statuses: Record<string, ConnectorStatus> = {
        ok: runningStatus(),
        broken: failedTaskStatus(),
        stuck: pausedStatus(),
      };
      service.getConnectorStatus = async (name: string) => statuses[name];

      const actual = await service.waitForConnectorsState(['ok', 'broken', 'stuck'], CONNECTOR_STATE.RUNNING, 20, 1);

      expect(actual.reached).toEqual(['ok']);
      expect(actual.notReached).toEqual([
        { name: 'broken', state: 'connector=RUNNING tasks=[0:FAILED]' },
        { name: 'stuck', state: 'connector=PAUSED tasks=[0:PAUSED]' },
      ]);
    });

    it('shares one time budget across all connectors instead of one timeout per connector', async () => {
      service.getConnectorStatus = async () => pausedStatus();
      const inputNames = Array.from({ length: 10 }, (_, index) => `c${index}`);
      const startedAt = Date.now();

      const actual = await service.waitForConnectorsState(inputNames, CONNECTOR_STATE.RUNNING, 30, 1);

      expect(actual.notReached).toHaveLength(10);
      expect(Date.now() - startedAt).toBeLessThan(1000);
    });

    it('stops polling a connector as soon as it has reached the state', async () => {
      let polls = 0;
      service.getConnectorStatus = async () => {
        polls += 1;
        return runningStatus();
      };

      const actual = await service.waitForConnectorsState(['a', 'b'], CONNECTOR_STATE.RUNNING, 1000, 1);

      expect(actual).toEqual({ reached: ['a', 'b'], notReached: [] });
      expect(polls).toBe(2);
    });

    it('treats a status lookup failure as not reached yet and keeps going', async () => {
      let calls = 0;
      service.getConnectorStatus = async () => {
        calls += 1;
        if (calls === 1) throw new Error('ECONNRESET');
        return runningStatus();
      };

      expect(await service.waitForConnectorsState(['a'], CONNECTOR_STATE.RUNNING, 1000, 1)).toEqual({
        reached: ['a'],
        notReached: [],
      });
    });

    it('returns immediately for an empty list', async () => {
      const mockStatus = vi.fn();
      service.getConnectorStatus = mockStatus;

      expect(await service.waitForConnectorsState([], CONNECTOR_STATE.RUNNING, 1000, 1)).toEqual({
        reached: [],
        notReached: [],
      });
      expect(mockStatus).not.toHaveBeenCalled();
    });
  });

  describe('restartConnectorWithTasks', () => {
    const buildService = (restartStatus: number, tasks: Array<{ id: number; state: string }> = []) => {
      const calls: Array<{ method: string; url: string; params?: unknown }> = [];
      const client = {
        async post(url: string, _body: unknown, options?: { params?: unknown }) {
          calls.push({ method: 'post', url, params: options?.params });
          return { status: restartStatus, data: restartStatus === 202 ? { name: 'c', tasks } : '' };
        },
        async get(url: string) {
          calls.push({ method: 'get', url });
          return { status: 200, data: { connector: { state: 'RUNNING' }, tasks } };
        },
      } as unknown as AxiosInstance;
      return { restartService: new KafkaConnectService({ kafkaConnectUrl: 'x', httpClient: client }), calls };
    };

    it('uses the Connect >= 3.0 includeTasks restart when the worker accepts it (202)', async () => {
      const { restartService, calls } = buildService(202, [{ id: 0, state: 'RESTARTING' }]);

      expect(await restartService.restartConnectorWithTasks('c')).toBe(true);
      expect(calls).toEqual([
        { method: 'post', url: '/connectors/c/restart', params: { includeTasks: true, onlyFailed: false } },
      ]);
    });

    it('falls back to per-task restarts when an older worker ignores the query params (204)', async () => {
      const { restartService, calls } = buildService(204, [
        { id: 0, state: 'FAILED' },
        { id: 1, state: 'RUNNING' },
      ]);

      await restartService.restartConnectorWithTasks('c');

      expect(calls.map((call) => `${call.method} ${call.url}`)).toEqual([
        'post /connectors/c/restart',
        'get /connectors/c/status',
        'post /connectors/c/tasks/0/restart',
        'post /connectors/c/tasks/1/restart',
      ]);
    });

    it('propagates a rejected restart', async () => {
      http.post.mockRejectedValue(new Error('409 rebalance in progress'));

      await expect(service.restartConnectorWithTasks('c')).rejects.toThrow(/409/);
    });
  });
});
